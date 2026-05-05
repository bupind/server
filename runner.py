import asyncio
import logging

from stellar_sdk import Keypair, Network, Server
from libs import classic_swap

logging.basicConfig(
    level=logging.INFO,
    format='[%(asctime)s] %(levelname)-8s - %(message)s',
    datefmt='%H:%M:%S'
)
logger = logging.getLogger("Funder")

ACCOUNT_LIST = [
]

CONFIG = {
    "NETWORK_PASSPHRASE": Network.PUBLIC_NETWORK_PASSPHRASE,
    "TRADER_SECRET": "",
    "HORIZON_URL": "https://stellarterm.com/horizon",
    "CHECK_INTERVAL": 200
}

async def fund_accounts_forever(trader_kp: Keypair, server: Server):
    logger.info(f"Funding monitor active for Trader: {trader_kp.public_key}")
    logger.info(f"Monitoring {len(ACCOUNT_LIST)} worker accounts.")

    while True:
        try:
            await classic_swap.check_and_fund_accounts(trader_kp, ACCOUNT_LIST)
            logger.info(f"Cycle completed. Sleeping for {CONFIG['CHECK_INTERVAL']}s...")

        except Exception as e:
            logger.error(f"Critical error in funding loop: {e}")

        await asyncio.sleep(CONFIG['CHECK_INTERVAL'])


async def main():
    server = Server(CONFIG["HORIZON_URL"])
    try:
        trader_kp = Keypair.from_secret(CONFIG["TRADER_SECRET"])
        await fund_accounts_forever(trader_kp, server)
    except Exception as e:
        logger.critical(f"Startup Error: {e}")


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        logger.warning("System stopped by user.")