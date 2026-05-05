#!/usr/bin/env python3

import asyncio
import logging
import signal

from stellar_sdk import Network, Keypair, Server, Asset, TransactionBuilder, SorobanServer, scval
from stellar_sdk.soroban_rpc import GetTransactionStatus
from stellar_sdk.xdr import SCVal

from libs.classic_swap import strict_send
from libs.common import fetch_data
from libs import invoke

logger = logging.getLogger(__name__)
logging.basicConfig(level=logging.INFO)

API_AMM_BACKEND = "https://amm-api.aqua.network"

NETWORK_PASSPHRASE = Network.PUBLIC_NETWORK_PASSPHRASE
HORIZON_SERVER = Server("https://stellarterm.com/horizon")
SOROBAN_SERVER = SorobanServer("https://mainnet.sorobanrpc.com")

XLM_ASSET = Asset.native()
USDC_ASSET = Asset("USDC", "GA5ZSEJYB37JRC5AVCIA5MOP4RHTM335X2KGX3IHOJAPP5RE34K4KZVN")
KALE_ASSET = Asset("KALE", "GBDVX4VELCDSQ54KQJYTNHXAHFLBCA77ZY2USQBM4CSHTTV7DME7KALE")

USDC_PRICE = 0.1
MIN_NATIVE_BALANCE = 400
MAX_WAIT_RETRIES = 1

TRADER_SECRETS = [
    "",
]

running = True


def shutdown():
    global running
    logger.info("Shutdown signal received...")
    running = False


class StellarBot:

    def __init__(self, secret):
        self.keypair = Keypair.from_secret(secret)
        self.previous_balances = {}

    async def strict_send_soroban(self, source_asset, destination_asset, source_amount):
        payload = {
            "token_in_address": source_asset.contract_id(NETWORK_PASSPHRASE),
            "token_out_address": destination_asset.contract_id(NETWORK_PASSPHRASE),
            "amount": int(round(source_amount * 10 ** 7))
        }

        url = f"{API_AMM_BACKEND}/pools/find-path/"
        swap_result = await fetch_data(url, "POST", payload)

        if not swap_result or not isinstance(swap_result, dict):
            return None, None, None, None

        if "swap_chain_xdr" not in swap_result or "amount" not in swap_result:
            return None, None, None, None

        pools = swap_result.get("pools", [])
        soroban_dest_amount_stroop = float(swap_result["amount"])
        soroban_dest_amount = soroban_dest_amount_stroop / 1e7
        soroban_fee = len(pools) * 0.05
        soroban_swap_chain_xdr = swap_result["swap_chain_xdr"]

        return soroban_fee, soroban_dest_amount, soroban_dest_amount_stroop, soroban_swap_chain_xdr

    async def fetch_balance(self):
        account = HORIZON_SERVER.load_account(self.keypair.public_key)
        account_balances = account.raw_data["balances"]

        modified_balances = [
            {
                "asset": Asset.native() if b["asset_type"] == "native"
                else Asset(b["asset_code"], b["asset_issuer"]),
                "balance": float(b["balance"]),
            }
            for b in account_balances
        ]

        xlm_balance = next((i for i in modified_balances if i["asset"] == XLM_ASSET), {"balance": 0})
        usdc_balance = next((i for i in modified_balances if i["asset"] == USDC_ASSET), {"balance": 0})

        xlm_bal = float(xlm_balance["balance"])

        # Setup aset dasar yang tidak boleh di-swap
        exclude_assets = [XLM_ASSET]

        # LOGIKA BARU:
        # Jika XLM sudah di atas/sama dengan batas minimum, masukkan USDC ke daftar pengecualian (jangan di-swap).
        # Sebaliknya, jika XLM di bawah batas, USDC tidak dikecualikan, sehingga bot akan menukarnya ke XLM.
        
        if xlm_bal >= MIN_NATIVE_BALANCE:
            exclude_assets.append(USDC_ASSET)

        modified_balances[:] = [
            b for b in modified_balances
            if b["asset"] not in exclude_assets and b["balance"] > 1e-7
        ]

        return xlm_bal, float(usdc_balance["balance"]), modified_balances, account

    async def submit_classic_tx(self, **kwargs):
        source_account = kwargs.get("source_account")
        source_amount = kwargs.get("source_amount")
        source_asset = kwargs.get("source_asset")
        dest_asset = kwargs.get("dest_asset")
        dest_amount = kwargs.get("dest_amount")
        dest_min = dest_amount * 0.999 ** 7
        paths = kwargs.get("paths")

        builder = TransactionBuilder(
            source_account=source_account,
            network_passphrase=NETWORK_PASSPHRASE,
            base_fee=10000000,
        )

        builder.append_path_payment_strict_send_op(
            source=self.keypair.public_key,
            destination=self.keypair.public_key,
            send_asset=source_asset,
            send_amount=f"{source_amount:.7f}",
            dest_asset=dest_asset,
            dest_min=f"{dest_min:.7f}",
            path=paths
        )

        envelope = builder.set_timeout(60).build()
        envelope.sign(self.keypair)

        logger.info(f"[{self.keypair.public_key[:6]}] Submitting Classic transaction...")
        HORIZON_SERVER.submit_transaction(envelope)

    async def submit_soroban_tx(self, **kwargs):
        token_in = kwargs.get("token_in")
        token_amount_in = kwargs.get("token_amount_in")
        soroban_dest_amount_stroop = kwargs.get("soroban_dest_amount_stroop")
        chained_path = kwargs.get("soroban_swap_chain_xdr")

        success, tx, simulate_resp = await invoke.simulate_contract(
            server=SOROBAN_SERVER,
            network=NETWORK_PASSPHRASE,
            source_account=self.keypair.public_key,
            trader_account=self.keypair.public_key,
            contract_id="CBQDHNBFBZYE4MKPWBSJOPIYLW4SFSXAXUTSXJN76GNKYVYPCKWC6QUK",
            method="swap_chained",
            contract_params=[
                scval.to_address(self.keypair.public_key),
                SCVal.from_xdr(chained_path),
                scval.to_address(token_in.contract_id(NETWORK_PASSPHRASE)),
                scval.to_uint128(int(round(token_amount_in * 10 ** 7))),
                scval.to_uint128(int(round(soroban_dest_amount_stroop * 0.9 ** 7)))
            ],
            is_simulation=False
        )

        if not success:
            logger.warning(f"[{self.keypair.public_key[:6]}] Soroban simulation failed")
            return

        tx.sign(self.keypair)
        transaction_resp = SOROBAN_SERVER.send_transaction(tx)

        wait_count = 0
        while wait_count < MAX_WAIT_RETRIES:
            tx_status = SOROBAN_SERVER.get_transaction(transaction_resp.hash)
            if tx_status.status == GetTransactionStatus.SUCCESS:
                logger.info(f"[{self.keypair.public_key[:6]}] Soroban transaction succeeded")
                break
            elif tx_status.status == GetTransactionStatus.FAILED:
                logger.error(f"[{self.keypair.public_key[:6]}] Soroban transaction failed")
                break
            await asyncio.sleep(1)
            wait_count += 1

    async def best_path(self, account, asset_to_swap, destination_asset):
        asset = asset_to_swap["asset"]
        amount = asset_to_swap["balance"]

        classic_fee = 0.0001

        classic_success, classic_source_asset, classic_source_amount, \
            classic_dest_asset, classic_dest_amount, classic_paths = \
            await strict_send(
                server=HORIZON_SERVER,
                source_asset=asset,
                source_amount=amount,
                destination_asset=destination_asset
            )

        soroban_fee, soroban_dest_amount, \
            soroban_dest_amount_stroop, soroban_swap_chain_xdr = \
            await self.strict_send_soroban(asset, destination_asset, amount)

        if classic_dest_amount is None and soroban_dest_amount is None:
            logger.warning(f"[{self.keypair.public_key[:6]}] No valid path found")
            return

        if classic_dest_amount is None:
            is_classic_more_profit = False
        elif soroban_dest_amount is None:
            is_classic_more_profit = True
        else:
            classic_final_amount = classic_dest_amount - classic_fee
            soroban_final_amount = soroban_dest_amount - soroban_fee

            if destination_asset is USDC_ASSET:
                classic_final_amount -= classic_fee * USDC_PRICE
                soroban_final_amount -= soroban_fee * USDC_PRICE

            is_classic_more_profit = classic_final_amount > soroban_final_amount

        if is_classic_more_profit:
            await self.submit_classic_tx(
                source_account=account,
                source_asset=classic_source_asset,
                source_amount=classic_source_amount,
                dest_asset=classic_dest_asset,
                dest_amount=classic_dest_amount,
                paths=classic_paths
            )
        else:
            await self.submit_soroban_tx(
                token_in=asset,
                token_amount_in=amount,
                soroban_dest_amount_stroop=soroban_dest_amount_stroop,
                soroban_swap_chain_xdr=soroban_swap_chain_xdr
            )

    async def swap(self, asset):
        xlm_balance, usdc_balance, balances, account = await self.fetch_balance()
        asset_to_swap = next((i for i in balances if i["asset"] == asset), None)
        if not asset_to_swap:
            return

        current_balance = asset_to_swap["balance"]
        asset_id = f"{asset.code}:{asset.issuer}" if not asset.is_native() else "XLM"

        previous_balance = self.previous_balances.get(asset_id)

        if previous_balance is not None and abs(previous_balance - current_balance) < 1e-7:
            if xlm_balance < MIN_NATIVE_BALANCE:
                await self.best_path(account, asset_to_swap, XLM_ASSET)
            else:
                await self.best_path(account, asset_to_swap, USDC_ASSET)

        self.previous_balances[asset_id] = current_balance


async def run_bot(secret):
    bot = StellarBot(secret)
    global running

    while running:
        try:
            xlm_balance, usdc_balance, balances, account = await bot.fetch_balance()

            for account_balance in balances:
                if not running:
                    break
                asset = account_balance["asset"]
                try:
                    await bot.swap(asset)
                except Exception as e:
                    logger.error(e)

            logger.info(f"[{bot.keypair.public_key[:6]}] Sleeping...")
            await asyncio.sleep(150)

        except asyncio.CancelledError:
            logger.info(f"[{bot.keypair.public_key[:6]}] Bot cancelled")
            break
        except Exception as e:
            logger.error(e)
            await asyncio.sleep(150)


async def main():
    global running

    loop = asyncio.get_running_loop()

    try:
        loop.add_signal_handler(signal.SIGINT, shutdown)
        loop.add_signal_handler(signal.SIGTERM, shutdown)
    except NotImplementedError:
        signal.signal(signal.SIGINT, lambda s, f: shutdown())

    tasks = [asyncio.create_task(run_bot(secret)) for secret in TRADER_SECRETS]

    while running:
        await asyncio.sleep(1)

    logger.info("Cancelling tasks...")
    for task in tasks:
        task.cancel()

    await asyncio.gather(*tasks, return_exceptions=True)

    logger.info("Bot stopped cleanly.")


if __name__ == '__main__':
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        logger.info("Force stopped.")
