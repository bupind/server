import asyncio
import logging
import time
import json
import random
import os
from itertools import cycle
from watchfiles import awatch

from stellar_sdk import SorobanServer, Server, Keypair, Network
from aggregator.aquarius import Aquarius, HTTPSessionManager
from libs import aggregator
from libs.stellar_asset import StellarAsset

# ================= LOGGING =================
logger = logging.getLogger()
logger.handlers.clear()

handler = logging.StreamHandler()
formatter = logging.Formatter("%(message)s")
formatter.converter = time.gmtime
handler.setFormatter(formatter)

logger.addHandler(handler)
logger.setLevel(logging.INFO)

# ================= CONFIG =================
WORKER_COUNT = 8
PAIR_FILE = "all.json"
TOP_N = 50
GLOBAL_CONCURRENCY = 40

SOROBAN_SERVER_LIST = ["http://127.0.0.1:11931"]

HORIZON_SERVER_LIST = [
    "https://horizon.stellar.lobstr.co",
    "https://horizon.stellarx.com",
    "https://stellarterm.com/horizon",
    "https://horizon.stellar.org",  # SDF fallback
]

ACCOUNT_LIST = [
]

PROFIT_SETTINGS = {
    "USDC": [(200, 0.05), (500, 0.08), (float("inf"), 0.10)],
    "NATIVE": [(50, 0.10), (100, 0.15), (float("inf"), 0.20)]
}

# ================= ADAPTIVE SCALING CONFIG =================
ADAPTIVE_HARD_CAP_MULTIPLIER = 5
ADAPTIVE_EMA_ALPHA = 0.4
ADAPTIVE_DECAY = 0.92

GLOBAL_SEM = asyncio.Semaphore(GLOBAL_CONCURRENCY)

pairs_state = {
    "data": [],
    "lock": asyncio.Lock()
}
processing_pairs: set = set()
processing_lock = asyncio.Lock()

pair_profit_history: dict = {}
pair_profit_lock = asyncio.Lock()


# ================= CLASSES =================

class SafeKeypairCycle:
    def __init__(self, secrets: list):
        self._kps = [Keypair.from_secret(s) for s in secrets]
        self._idx = 0
        self._lock = asyncio.Lock()

    async def next(self) -> Keypair:
        async with self._lock:
            kp = self._kps[self._idx % len(self._kps)]
            self._idx += 1
            return kp

    async def next_different(self, exclude_pubkey: str) -> Keypair:
        async with self._lock:
            for _ in range(len(self._kps)):
                kp = self._kps[self._idx % len(self._kps)]
                self._idx += 1
                if kp.public_key != exclude_pubkey:
                    return kp
            return self._kps[0]


class SmartServerCycle:
    """
    Round-robin horizon server dengan cooldown saat error/timeout.
    Server yang timeout dikooldown 60s supaya tidak terus dipilih.
    """
    def __init__(self, servers: list, cooldown: float = 60.0):
        self.servers = servers
        self.cooldown = cooldown
        self._errors: dict = {}
        self._idx = 0
        self._lock = asyncio.Lock()

    async def next(self):
        async with self._lock:
            now = time.monotonic()
            for _ in range(len(self.servers)):
                server = self.servers[self._idx % len(self.servers)]
                self._idx += 1
                last_err = self._errors.get(id(server), 0)
                if now - last_err > self.cooldown:
                    return server
            # semua server error, pilih yang paling lama error-nya
            return min(self.servers, key=lambda s: self._errors.get(id(s), 0))

    async def mark_error(self, server):
        async with self._lock:
            self._errors[id(server)] = time.monotonic()
            logger.warning(
                f"[SmartCycle] Server error/timeout: {getattr(server, '_server_url', server)}"
            )


class PathCache:
    """Cache hasil path finding untuk hindari request duplikat antar worker."""

    def __init__(self, ttl: float = 5.0):
        self.ttl = ttl
        self._cache: dict = {}
        self._lock = asyncio.Lock()

    async def get(self, key: str):
        async with self._lock:
            if key in self._cache:
                ts, val = self._cache[key]
                if time.monotonic() - ts < self.ttl:
                    return val
            return None

    async def set(self, key: str, val):
        async with self._lock:
            self._cache[key] = (time.monotonic(), val)
            now = time.monotonic()
            expired = [k for k, (ts, _) in self._cache.items() if now - ts > self.ttl * 2]
            for k in expired:
                del self._cache[k]


# ================= CONFIG FUNCS =================

def get_pair_id(pair: dict) -> str:
    return f"{pair['token_in'].asset.code}:{pair['token_out'].asset.code}"


def get_dynamic_profit(asset, amount: float) -> float:
    asset_code = asset.asset.code if hasattr(asset, 'asset') else getattr(asset, 'code', 'native')
    category = "USDC" if asset_code == "USDC" else "NATIVE"
    for limit, profit in PROFIT_SETTINGS.get(category, PROFIT_SETTINGS["NATIVE"]):
        if amount < limit:
            return profit
    return 0.05


def get_amount_range(
        liquidity: float,
        base_code: str,
        volume_usd: float = 0.0,
        score: float = 0.0,
) -> tuple:
    vol_ratio = volume_usd / liquidity if liquidity > 0 else 0

    if vol_ratio >= 0.5 or score < 0.1:
        market = "crash"
    elif vol_ratio >= 0.05 and score >= 0.4:
        market = "hot"
    else:
        market = "normal"

    def apply_market(min_amt: int, max_amt: int) -> tuple:
        if market == "crash":
            res_min, res_max = max(1, min_amt // 2), max(1, max_amt // 2)
        elif market == "hot":
            multiplier = 1.0 + min(score, 1.0)
            res_min, res_max = min_amt, int(max_amt * multiplier)
        else:
            res_min, res_max = min_amt, max_amt

        final_max = min(res_max, 300)   # hard cap aset 300
        final_min = min(res_min, 250)
        if final_min >= final_max:
            final_min = max(1, final_max - 5)

        return final_min, final_max

    if base_code in ("native", "XLM"):
        if liquidity >= 1_000_000:
            base = (150, 300)
        elif liquidity >= 500_000:
            base = (100, 250)
        elif liquidity >= 100_000:
            base = (80, 200)
        elif liquidity >= 50_000:
            base = (60, 150)
        elif liquidity >= 10_000:
            base = (40, 100)
        elif liquidity >= 5_000:
            base = (20, 60)
        elif liquidity >= 1_000:
            base = (10, 40)
        else:
            base = (1, 10)
    else:
        if liquidity >= 1_000_000:
            base = (150, 300)
        elif liquidity >= 500_000:
            base = (100, 250)
        elif liquidity >= 100_000:
            base = (80, 200)
        elif liquidity >= 10_000:
            base = (50, 150)
        elif liquidity >= 1_000:
            base = (20, 80)
        else:
            base = (1, 10)

    return apply_market(*base)


def get_adaptive_amount(min_amt: int, max_amt: int, last_profit_ratio: float = 0.0) -> int:
    """
    Menghitung amount secara adaptif berdasarkan profit ratio EMA terakhir.

    Skala:
      profit_ratio >= 20%  -> 4x base amount
      profit_ratio >= 10%  -> 3x base amount
      profit_ratio >= 5%   -> 2x base amount
      profit_ratio >= 2%   -> 1.5x base amount
      profit_ratio <  2%   -> 1x base amount
    """
    base = random.randint(min_amt, max_amt) if min_amt < max_amt else min_amt

    if last_profit_ratio <= 0:
        return base

    if last_profit_ratio >= 0.20:
        scale = 4.0
    elif last_profit_ratio >= 0.10:
        scale = 3.0
    elif last_profit_ratio >= 0.05:
        scale = 2.0
    elif last_profit_ratio >= 0.02:
        scale = 1.5
    else:
        scale = 1.0

    scaled = int(base * scale)
    hard_cap = max_amt * ADAPTIVE_HARD_CAP_MULTIPLIER
    return min(scaled, hard_cap)


def load_pairs(stellar_asset, base_assets):
    try:
        with open(PAIR_FILE) as f:
            data = json.load(f)
    except Exception as e:
        logger.error(f"Failed to read PAIR_FILE '{PAIR_FILE}': {e}")
        return []

    pairs = []
    skipped = 0
    for item in data:
        asset = item.get("asset")
        if not asset:
            continue

        code, issuer = asset.split(":")
        liquidity = float(item.get("liquidity", 0))
        volume_usd = float(item.get("volume_usd", 0.0))
        score = float(item.get("score", 0.0))

        # Skip pair dengan likuiditas dan score terlalu rendah
        if score < 0.3 and liquidity < 10_000:
            skipped += 1
            continue

        token_out = stellar_asset.add(code, issuer)

        for base in base_assets:
            base_code = base.asset.code if hasattr(base, 'asset') else getattr(base, 'code', 'native')
            min_amt, max_amt = get_amount_range(liquidity, base_code, volume_usd, score)
            pairs.append({
                "token_in": base,
                "token_out": token_out,
                "min_amount": min_amt,
                "max_amount": max_amt,
                "liquidity": liquidity,
                "volume_usd": volume_usd,
                "score": score,
            })

    logger.info(f"Loaded {len(pairs)} pairs (skipped {skipped} low-quality)")
    return pairs


def load_config():
    return {
        "NETWORK_PASSPHRASE": Network.PUBLIC_NETWORK_PASSPHRASE,
        "TRADER_SECRET": "",
        "MIN_PROFIT_DYNAMIC": get_dynamic_profit,
    }


# ================= TASKS =================

async def pair_reloader(stellar_asset, base_assets):
    pair_path = os.path.abspath(PAIR_FILE)

    while True:
        try:
            if not os.path.exists(pair_path):
                logger.warning(f"PAIR_FILE not found: {pair_path}")
                await asyncio.sleep(5)
                continue

            new_pairs = load_pairs(stellar_asset, base_assets)
            if not new_pairs:
                logger.warning("No pairs loaded; waiting for valid file...")
                await asyncio.sleep(5)
                continue

            async with pairs_state["lock"]:
                pairs_state["data"] = new_pairs
            logger.info(f"Pairs loaded/reloaded: {len(new_pairs)}")

            async for changes in awatch(os.path.dirname(pair_path), step=300):
                if any(
                        pair_path == os.path.abspath(str(p))
                        for _, p in changes
                ):
                    logger.info("PAIR_FILE changed, reloading...")
                    break

        except Exception as e:
            logger.error(f"Pair reload error: {e}")
            await asyncio.sleep(10)


async def process_pair(name, pair, source_kp, kp_safe, h_smart, s_cycle, app, config):
    min_amt = pair["min_amount"]
    max_amt = pair["max_amount"]
    pid = get_pair_id(pair)

    async with pair_profit_lock:
        last_ratio = pair_profit_history.get(pid, 0.0)

    amount = get_adaptive_amount(min_amt, max_amt, last_ratio)
    if amount <= 0:
        return

    async with processing_lock:
        if pid in processing_pairs:
            return
        processing_pairs.add(pid)

    profit = None
    try:
        horizon = await h_smart.next()
        soroban = next(s_cycle)
        second_kp = await kp_safe.next_different(source_kp.public_key)
        min_profit = config["MIN_PROFIT_DYNAMIC"](pair["token_in"], amount)

        try:
            async with GLOBAL_SEM:
                profit = await app.swap_from_soroban(
                    token_in=pair["token_in"],
                    token_out=pair["token_out"],
                    token_amount_in=amount,
                    source_key_pair=source_kp,
                    source_key_pairs=second_kp,
                    soroban_server=soroban,
                    horizon_server=horizon,
                    min_profit=min_profit,
                )

                if profit is None:
                    profit = await app.swap_from_classic(
                        token_in=pair["token_in"],
                        token_out=pair["token_out"],
                        token_amount_in=amount,
                        source_key_pair=source_kp,
                        source_key_pairs=second_kp,
                        soroban_server=soroban,
                        horizon_server=horizon,
                        min_profit=min_profit,
                    )

        except Exception as e:
            err_msg = str(e).lower()
            if "timeout" in err_msg or "timed out" in err_msg or "eof" in err_msg:
                await h_smart.mark_error(horizon)
            logger.error(f"[{name}] {pid} error: {e}")

    finally:
        async with processing_lock:
            processing_pairs.discard(pid)

    # ===== UPDATE PROFIT HISTORY =====
    async with pair_profit_lock:
        prev_ratio = pair_profit_history.get(pid, 0.0)

        if profit is None:
            decayed = prev_ratio * ADAPTIVE_DECAY
            pair_profit_history[pid] = decayed
            if prev_ratio > 0:
                logger.debug(
                    f"[{name}] {pid} | no exec | ema decay: {prev_ratio:.4%} -> {decayed:.4%}"
                )

        elif profit <= 0:
            pair_profit_history[pid] = 0.0

        else:
            current_ratio = profit / amount
            new_ratio = prev_ratio * (1 - ADAPTIVE_EMA_ALPHA) + current_ratio * ADAPTIVE_EMA_ALPHA
            pair_profit_history[pid] = new_ratio

            next_amount = get_adaptive_amount(min_amt, max_amt, new_ratio)
            logger.info(
                f"[{name}] {pid} | "
                f"profit={profit:.4f} | ratio={current_ratio:.4%} | "
                f"ema={new_ratio:.4%} | next_amt={next_amount}"
            )


async def worker(name, worker_id, source_secret, kp_safe, h_smart, s_cycle, app, config):
    source_kp = Keypair.from_secret(source_secret)
    sem = asyncio.Semaphore(5)
    consecutive_empty = 0

    async def process_with_sem(pair):
        async with sem:
            await process_pair(name, pair, source_kp, kp_safe, h_smart, s_cycle, app, config)

    while True:
        async with pairs_state["lock"]:
            pairs = pairs_state["data"][:]

        if not pairs:
            consecutive_empty += 1
            await asyncio.sleep(min(2 ** consecutive_empty, 30))
            continue

        consecutive_empty = 0

        my_pairs = [p for i, p in enumerate(pairs) if i % WORKER_COUNT == worker_id]

        chunk_size = 15
        for i in range(0, len(my_pairs), chunk_size):
            chunk = my_pairs[i:i + chunk_size]
            tasks = [process_with_sem(p) for p in chunk]
            await asyncio.gather(*tasks, return_exceptions=True)
            await asyncio.sleep(0.2)

        await asyncio.sleep(1)


# ================= MAIN =================

async def main():
    config = load_config()

    http_manager = HTTPSessionManager()
    await http_manager.init()

    try:
        stellar_asset = StellarAsset(Network.PUBLIC_NETWORK_PASSPHRASE)
        h_smart = SmartServerCycle(
            [Server(url) for url in HORIZON_SERVER_LIST],
            cooldown=60.0
        )

        s_cycle = cycle([SorobanServer(url) for url in SOROBAN_SERVER_LIST])
        kp_safe = SafeKeypairCycle(ACCOUNT_LIST)

        usdc_asset = stellar_asset.add(
            "USDC",
            "GA5ZSEJYB37JRC5AVCIA5MOP4RHTM335X2KGX3IHOJAPP5RE34K4KZVN"
        )
        xlm_asset = stellar_asset.add("native")
        base_assets = [xlm_asset]

        initial_pairs = load_pairs(stellar_asset, base_assets)
        if not initial_pairs:
            logger.error("No initial pairs loaded; stopping.")
            return

        async with pairs_state["lock"]:
            pairs_state["data"] = initial_pairs

        trader_kp = Keypair.from_secret(config["TRADER_SECRET"])

        app = Aquarius(
            http_manager=http_manager,
            aggregator=aggregator.get(aggregator.AQUARIUS),
            network=config["NETWORK_PASSPHRASE"],
            trader_key_pair=trader_kp,
            min_profit=0.05
        )

        tasks = [asyncio.create_task(pair_reloader(stellar_asset, base_assets))]

        for i in range(WORKER_COUNT):
            source_secret = ACCOUNT_LIST[i % len(ACCOUNT_LIST)]
            tasks.append(asyncio.create_task(
                worker(
                    name=f"worker-{i + 1}",
                    worker_id=i,
                    source_secret=source_secret,
                    kp_safe=kp_safe,
                    h_smart=h_smart,
                    s_cycle=s_cycle,
                    app=app,
                    config=config,
                )
            ))

        logger.info(f"Started {len(tasks)} tasks ({WORKER_COUNT} workers + reloader)")
        await asyncio.gather(*tasks)

    except KeyboardInterrupt:
        logger.warning("Stopped by user")
    finally:
        await http_manager.close()


if __name__ == "__main__":
    asyncio.run(main())