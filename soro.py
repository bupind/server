#!/usr/bin/env python3
import asyncio
import random
import logging
from itertools import cycle

from stellar_sdk import SorobanServer, Server, Keypair, Network
from aggregator.soroswap import Soroswap, HTTPSessionManager
from libs import stellar_asset

# --- CONFIG ---------------------------------------------------
CONCURRENCY = 3  # naikkan, 1 worker terlalu lambat

SOROBAN_SERVERS = [
    "http://38.242.193.94:11931",
    "http://161.97.134.123:11931",
]

HORIZON_SERVERS = [
    "https://horizon.stellar.org",
    "https://horizon.stellar.lobstr.co",  # tambah fallback
    "https://horizon.stellarx.com",
]

ACCOUNTS = [
]

TRADE_PAIRS = [
    {"min": 100, "max": 150, "in": stellar_asset.native, "out": stellar_asset.USDC},
    {"min": 100, "max": 150, "in": stellar_asset.native, "out": stellar_asset.EURC},
]

TRADER_SECRET = ""
MIN_PROFIT    = 0.1

WORKER_SLEEP  = 0.1

# --- LOGGING --------------------------------------------------
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)-7s | %(message)s",
    datefmt="%H:%M:%S",
)
logger = logging.getLogger(__name__)

# --- FIX: patch aiohttp/requests User-Agent -------------------
# Horizon.stellar.org menolak request tanpa User-Agent (HTTP 403)
# HTTPSessionManager dari Soroswap kemungkinan pakai aiohttp.
# Patch default headers sebelum session dibuat.
try:
    import aiohttp
    _orig_init = aiohttp.ClientSession.__init__
    def _patched_init(self, *args, **kwargs):
        headers = kwargs.pop("headers", {}) or {}
        headers.setdefault("User-Agent", "Mozilla/5.0 (compatible; stellar-bot/1.0)")
        headers.setdefault("Accept", "application/json")
        kwargs["headers"] = headers
        _orig_init(self, *args, **kwargs)
    aiohttp.ClientSession.__init__ = _patched_init
    logger.info("aiohttp User-Agent patch applied")
except ImportError:
    pass

# Patch requests juga (untuk Server/SorobanServer yang sync)
try:
    import requests
    _orig_send = requests.Session.send
    def _patched_send(self, request, **kwargs):
        request.headers.setdefault("User-Agent", "Mozilla/5.0 (compatible; stellar-bot/1.0)")
        request.headers.setdefault("Accept", "application/json")
        kwargs.setdefault("timeout", 10)
        return _orig_send(self, request, **kwargs)
    requests.Session.send = _patched_send
    logger.info("requests User-Agent patch applied")
except ImportError:
    pass
# --------------------------------------------------------------


async def worker(
    worker_id: int,
    app: Soroswap,
    pairs: list,
    kp_cycle,
    horizon_servers: list[Server],
    soroban_servers: list[SorobanServer],
):
    logger.info(f"[worker-{worker_id}] started")

    while True:
        try:
            pair   = random.choice(pairs)
            amount = random.randint(pair["min"], pair["max"])

            # FIX: ambil dua keypair berbeda dengan cara aman
            kp1 = next(kp_cycle)
            kp2 = next(kp_cycle)
            # Pastikan kp1 != kp2 tanpa infinite loop
            attempts = 0
            while kp1.public_key == kp2.public_key and attempts < len(ACCOUNTS):
                kp2 = next(kp_cycle)
                attempts += 1
            if kp1.public_key == kp2.public_key:
                await asyncio.sleep(WORKER_SLEEP)
                continue

            # FIX: pilih server secara random, bukan cycle yang bisa tabrakan
            horizon = random.choice(horizon_servers)
            soroban = random.choice(soroban_servers)

            kwargs = dict(
                token_in=pair["in"],
                token_out=pair["out"],
                token_amount_in=amount,
                source_key_pair=kp1,
                source_key_pairs=kp2,
                soroban_server=soroban,
                horizon_server=horizon,
            )

            try:
                await app.swap_from_soroban(**kwargs)
                logger.info(
                    f"[worker-{worker_id}] swap OK "
                    f"{pair['in'].code}?{pair['out'].code} amt={amount}"
                )
            except Exception as e:
                logger.debug(f"[worker-{worker_id}] swap failed: {e}")

        except asyncio.CancelledError:
            logger.info(f"[worker-{worker_id}] cancelled")
            break
        except Exception as e:
            logger.debug(f"[worker-{worker_id}] unexpected: {e}")

        await asyncio.sleep(WORKER_SLEEP)


async def main():
    http_manager = HTTPSessionManager()
    await http_manager.init()

    app = Soroswap(
        http_manager=http_manager,
        network=Network.PUBLIC_NETWORK_PASSPHRASE,
        trader_key_pair=Keypair.from_secret(TRADER_SECRET),
        min_profit=MIN_PROFIT,
    )

    keypairs       = [Keypair.from_secret(k) for k in ACCOUNTS]
    kp_cycle       = cycle(keypairs)


    horizon_servers = [Server(h) for h in HORIZON_SERVERS]
    soroban_servers = [SorobanServer(s) for s in SOROBAN_SERVERS]

    logger.info(f"Bot started | workers={CONCURRENCY} | pairs={len(TRADE_PAIRS)} | accounts={len(keypairs)}")

    tasks = [
        asyncio.create_task(
            worker(i, app, TRADE_PAIRS, kp_cycle, horizon_servers, soroban_servers)
        )
        for i in range(CONCURRENCY)
    ]

    try:
        await asyncio.gather(*tasks)
    except (KeyboardInterrupt, asyncio.CancelledError):
        logger.info("Stopping...")
    finally:
        for t in tasks:
            t.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        await http_manager.close()
        logger.info("Bot stopped")


if __name__ == "__main__":
    asyncio.run(main())