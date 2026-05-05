import asyncio
import itertools
import json
import logging
import signal
from collections import defaultdict

import networkx as nx
import numpy as np
from stellar_sdk import Network, SorobanServer, Asset, Server, Keypair, TransactionBuilder, scval

from libs import stellar_asset
from libs.common import fetch_data, to_asset, to_asset_str

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(name)s - %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S"
)
logger = logging.getLogger(__name__)

# ================= KONSTANTA =================

API_AMM_BACKEND = "https://amm-api.aqua.network"
NETWORK_PASSPHRASE = Network.PUBLIC_NETWORK_PASSPHRASE
SOROBAN_RPC_URL = "https://soroban-rpc.aqua.network"
SOROBAN_SERVER = SorobanServer(SOROBAN_RPC_URL)
HORIZON_SERVER = Server("https://horizon.stellarx.com")

PRICE_PRECISION = 1e7

# --- Filter threshold ---
MIN_VOLUME_USD = 5
MIN_LIQUIDITY_USD = 10
MIN_TURNOVER_RATIO = 0.001
MIN_SCORE_THRESHOLD = 0.05  # Dinaikkan dari 0.01 agar lebih selektif
MIN_RESERVE = 50

# --- Penalty score berdasarkan jumlah hop ---
# Path lebih panjang = slippage lebih besar = score dikurangi
HOP_PENALTY = {1: 1.0, 2: 0.85, 3: 0.65}

# --- Path finding ---
MAX_HOP_CUTOFF = 7
MAX_HOP_COMBOS = 500

# --- Whitelist intermediate node untuk path 3-hop ---
# Node di luar whitelist hanya boleh jadi intermediate di path 2-hop
# Catatan: USDC di-blacklist sebagai token_out target, tapi tetap boleh
# jadi intermediate node untuk routing. Ini disengaja dan bukan bug.
INTERMEDIATE_WHITELIST = {
    "native",
    "USDC:GA5ZSEJYB37JRC5AVCIA5MOP4RHTM335X2KGX3IHOJAPP5RE34K4KZVN",
    "AQUA:GBNZILSTVQZ4R7IKQDGHYGY2QXL5QOFJYQMXPKWRRM5PAV7Y4M67AQUA",
}

TRUST_TIMEOUT_SECONDS = 300
LOOP_INTERVAL_SECONDS = 1800
FETCH_RETRY_ATTEMPTS = 3
FETCH_RETRY_DELAY = 5

ALLOWED_POOL_TYPES = {"stable", "constant_product"}

_USDC = Asset("USDC", "GA5ZSEJYB37JRC5AVCIA5MOP4RHTM335X2KGX3IHOJAPP5RE34K4KZVN")
XLM = Asset.native()

TARGET_SOURCE_SWAP = [XLM, _USDC]

_BLACK_LIST_RAW = [
    ("BTC", "GDPJALI4AZKUU2W426U5WKMAT6CN3AJRPIIRYR2YM54TL2GDWO5O2MZM"),
    ("PYUSD", "GDQE7IXJ4HUHV6RQHIUPRJSEZE4DRS5WY577O2FY6YQ5LVWZ7JZTU2V5"),
    ("yUSDC", "GDGTVWSM4MGS4T7Z6W4RPWOCHE2I6RDFCIFZGS3DOA63LWQTRNZNTTFF"),
    ("SBI", "GCTDYFFN5JIXGHW2Y5L6WLBMIKE3MYWMUJV3U2FY27WYR6IVXQIAUCR3"),
    ("USDP", "GDTEQF6YGCKLIBD37RJZE5GTL3ZY6CBQIKH7COAW654SYEBE6XJJOLOW"),
    ("FOOD", "GBYYKQYUY2XWVMM4VFCBJJVCCQC3QJ3BCLV4276DWHY4BQ7V5AB4U5VA"),
    ("POINTS", "GDARCVAHFMA7GCCULAPCRAV7VXSFFMNOP3X6ZONDJU4SCJULZ6IJ77QD"),
    ("KOL", "GBCQIGV4IEWI3CSB4KLQ7HLZSS4CW4FDMGX7NL5YPKFS2SQAEMT7VJAM"),
    ("XRP", "GBXRPL45NPHCVMFFAYZVUVFFVKSIZ362ZXFP7I2ETNQ3QKZMFLPRDTD5"),
    ("yXLM", "GARDNV3Q7YGT4AKSDF25LT32YSCCW4EV22Y2TV3I2PU2MMXJTEDL5T55"),
    ("sUSD", "GCHW7CWI7GMIYQYFXMFJNJX5645XGWIINIAEQK3SABQO6CAYL5T7JYIH"),
    ("USDC", "GA5ZSEJYB37JRC5AVCIA5MOP4RHTM335X2KGX3IHOJAPP5RE34K4KZVN"),
    ("USDP", "GDTEQF6YGCKLIBD37RJZE5GTL3ZY6CBQIKH7COAW654SYEBE6XJJOLOW"),
  #  ("SHX", "GDSTRSHXHGJ7ZIVRBXEYE5Q74XUVCUSEKEBR7UCHEUUEK72N7I7KJ6JH"),
    ("VELO",   "GDM4RQUQQUVSKQA7S6EM7XBZP3FCGH4Q7CL6TABQ7B2BEJ5ERARM2M5M"),
    ("AQUA",   "GBNZILSTVQZ4R7IKQDGHYGY2QXL5QOFJYQMXPKWRRM5PAV7Y4M67AQUA"),
]

BLACK_LIST_ASSETS: set[Asset] = {Asset(code, issuer) for code, issuer in _BLACK_LIST_RAW}
_BLACK_LIST_KEYS: set[str] = {f"{code}:{issuer}" for code, issuer in _BLACK_LIST_RAW}

TRADER_SECRETS = [
    "",
]

_shutdown_event = asyncio.Event()


def _register_signals():
    loop = asyncio.get_running_loop()

    def _handle(signum):
        logger.info(f"Signal {signum} diterima, shutdown...")
        _shutdown_event.set()
        for sig in (signal.SIGINT, signal.SIGTERM):
            loop.remove_signal_handler(sig)

    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, _handle, sig)


# ================= HELPER =================

def get_key(asset: Asset) -> str:
    return "native" if asset.is_native() else f"{asset.code}:{asset.issuer}"


def is_blacklisted(asset: Asset) -> bool:
    return get_key(asset) in _BLACK_LIST_KEYS


def path_key(source_asset: Asset, target_asset: Asset) -> str:
    return f"{get_key(source_asset)}_{get_key(target_asset)}"


# ================= SCORING =================

def score_asset(liquidity: float, volume_usd: float, hop_count: int = 1) -> float:
    """
    Score komposit dengan penalty untuk path panjang:
    - liq_score  : log-scale agar pool 10K dan 1M tidak terlalu jauh beda
    - vol_score  : kuadratik — pair turnover tinggi dapat bonus besar
    - momentum   : multiplier jika turnover > 50% liquidity (sangat aktif)
    - hop_penalty: path lebih panjang = risiko slippage lebih besar

    hop_count:
      1 = direct (XLM -> TOKEN)
      2 = 1 intermediate (XLM -> USDC -> TOKEN)
      3 = 2 intermediate (XLM -> USDC -> AQUA -> TOKEN)
    """
    if liquidity <= 0:
        return 0.0

    turnover = volume_usd / liquidity

    liq_score = min(np.log1p(liquidity) / np.log1p(1_000_000), 1.0)
    vol_score = min((turnover / 0.1) ** 2, 1.0)
    momentum = 1.0 + min(turnover / 0.5, 0.5)  # max bonus 1.5x

    raw = (liq_score * 0.3 + vol_score * 0.7) * momentum

    # Terapkan penalty berdasarkan jumlah hop
    penalty = HOP_PENALTY.get(hop_count, 0.5)
    return round(raw * penalty, 4)


# ================= FETCH DENGAN RETRY =================

async def fetch_data_with_retry(
        url: str,
        method: str,
        attempts: int = FETCH_RETRY_ATTEMPTS,
        delay: float = FETCH_RETRY_DELAY,
):
    last_exc = None
    for attempt in range(1, attempts + 1):
        try:
            data = await fetch_data(url, method)
            if data:
                return data
            logger.warning(f"fetch_data_with_retry: response kosong (attempt {attempt}/{attempts})")
        except Exception as e:
            last_exc = e
            logger.warning(f"fetch_data_with_retry: error attempt {attempt}/{attempts}: {e}")
        if attempt < attempts:
            await asyncio.sleep(delay * attempt)
    logger.error(f"fetch_data_with_retry: semua attempt gagal untuk {url}. Error terakhir: {last_exc}")
    return None


# ================= GRAPH =================

def add_or_update_edge(
        graph: nx.MultiGraph,
        asset_a: Asset,
        asset_b: Asset,
        reserve_a,
        reserve_b,
        data: dict,
):
    a = np.float64(reserve_a)
    b = np.float64(reserve_b)

    if not (np.greater(a, MIN_RESERVE) and np.greater(b, MIN_RESERVE)):
        return

    key = data.get("index")
    existing = graph.get_edge_data(asset_a, asset_b, default={})
    if key in existing:
        graph[asset_a][asset_b][key].update({
            "reserves": {asset_a: a, asset_b: b},
            "data": data,
        })
    else:
        graph.add_edge(
            asset_a, asset_b,
            key=key,
            reserves={asset_a: a, asset_b: b},
            data=data,
        )


def build_graph(pool_data: list) -> nx.MultiGraph:
    graph = nx.MultiGraph()

    for pool in pool_data:
        soroban_tokens = pool.get("tokens_str", [])
        soroban_reserves = pool.get("reserves", [])

        pooled_assets = []
        for token in soroban_tokens:
            try:
                if not token:
                    continue
                pooled_assets.append(
                    Asset.native() if token == "native" else to_asset(token)
                )
            except Exception as e:
                logger.warning(f"build_graph: token skip '{token}': {e}")

        for i, j in itertools.combinations(range(len(pooled_assets)), 2):
            add_or_update_edge(
                graph,
                pooled_assets[i], pooled_assets[j],
                soroban_reserves[i], soroban_reserves[j],
                pool,
            )

    return graph


# ================= PATH FINDING =================

def find_chained(
        graph: nx.MultiGraph,
        token_in: Asset,
        token_out: Asset,
        cutoff: int = MAX_HOP_CUTOFF,
) -> list:
    try:
        raw_paths = list(nx.all_simple_paths(graph, token_in, token_out, cutoff=cutoff))
    except (nx.NetworkXNoPath, nx.NodeNotFound):
        return []

    seen_paths: set = set()
    unique_paths = []
    for p in raw_paths:
        # Untuk path 3-hop (len==4), intermediate harus ada di INTERMEDIATE_WHITELIST
        # agar tidak melewati asset eksotis yang slippage-nya besar
        middle_nodes = p[1:-1]
        if len(p) > 3:
            if not all(get_key(n) in INTERMEDIATE_WHITELIST for n in middle_nodes):
                continue

        tup = tuple(p)
        if tup not in seen_paths:
            seen_paths.add(tup)
            unique_paths.append(p)

    all_chained = []
    for path in unique_paths:
        hop_edges = []
        valid_path = True

        for i in range(len(path) - 1):
            a, b = path[i], path[i + 1]
            edge_dict = graph.get_edge_data(a, b, default={})
            if not edge_dict:
                valid_path = False
                break

            seen_per_pair: set = set()
            options = []
            for key, attr in edge_dict.items():
                data = attr.get("data", {})
                idx = data.get("index")
                if idx in seen_per_pair:
                    continue
                seen_per_pair.add(idx)
                options.append({
                    "addresses": data.get("tokens_addresses"),
                    "bytes": idx,
                    "address": b.contract_id(NETWORK_PASSPHRASE),
                })

            if not options:
                valid_path = False
                break

            hop_edges.append(options)

        if not valid_path:
            continue

        route = "->".join([asset.code for asset in path])
        total_combos = 1
        for opts in hop_edges:
            total_combos *= len(opts)

        if total_combos > MAX_HOP_COMBOS:
            logger.debug(
                f"find_chained: route '{route}' memiliki {total_combos} kombinasi, "
                f"dipotong ke {MAX_HOP_COMBOS}"
            )

        combo_count = 0
        for combo in itertools.product(*hop_edges):
            if combo_count >= MAX_HOP_COMBOS:
                break
            combo_count += 1

            chained_path = scval.to_vec([
                scval.to_vec([
                    scval.to_vec([scval.to_address(addr) for addr in entry["addresses"]]),
                    scval.to_bytes(bytes.fromhex(entry["bytes"])),
                    scval.to_address(entry["address"]),
                ])
                for entry in combo
            ])
            all_chained.append({
                "route": route,
                "chained_path": chained_path,
            })

    return all_chained


# ================= DATA POOL =================

async def get_pool_data() -> list:
    pool_url = (
        f"{API_AMM_BACKEND}/pools/"
        f"?pool_type=&sort=-liquidity&page=1&size=1000&search="
    )
    data = await fetch_data_with_retry(pool_url, "GET")

    if not data or "items" not in data:
        logger.error("get_pool_data: response tidak valid atau kosong")
        return []

    total = len(data["items"])
    filtered_items = []

    try:
        for item in data["items"]:
            if float(item.get("total_share", 0)) <= 0:
                continue
            if item.get("swap_killed", True):
                continue
            if item.get("deposit_killed", True):
                continue
            if item.get("pool_type") not in ALLOWED_POOL_TYPES:
                continue

            vol = float(item.get("volume_usd", 0)) / PRICE_PRECISION
            liq = float(item.get("liquidity_usd", 0)) / PRICE_PRECISION

            if vol < MIN_VOLUME_USD:
                continue
            if liq < MIN_LIQUIDITY_USD:
                continue

            turnover = vol / liq if liq > 0 else 0
            if turnover < MIN_TURNOVER_RATIO:
                continue

            filtered_items.append(item)

    except (ValueError, TypeError) as e:
        logger.error(f"get_pool_data: gagal filter items: {e}")
        return []

    logger.info(
        f"get_pool_data: {len(filtered_items)} pool lolos filter dari {total} total "
        f"(vol>={MIN_VOLUME_USD}$ | liq>={MIN_LIQUIDITY_USD}$ | turnover>={MIN_TURNOVER_RATIO})"
    )
    return filtered_items


def get_all_asset(pool_data: list) -> list:
    all_assets: set = set()

    for pool in pool_data:
        for token in pool.get("tokens_str", []):
            try:
                if not token or ":" not in token:
                    continue
                asset = to_asset(token)
                if not is_blacklisted(asset):
                    all_assets.add((asset.code, asset.issuer))
            except Exception as e:
                logger.warning(f"get_all_asset: token skip '{token}': {e}")

    return [Asset(code, issuer) for code, issuer in all_assets]


# ================= CHAINED PATH =================

def get_chained(
        graph: nx.MultiGraph,
        all_assets: list,
        source_asset: Asset,
) -> dict:
    all_paths = defaultdict(list)

    for target_asset in all_assets:
        if target_asset == source_asset:
            continue
        all_paths[path_key(source_asset, target_asset)] = find_chained(
            graph, source_asset, target_asset
        )
        all_paths[path_key(target_asset, source_asset)] = find_chained(
            graph, target_asset, source_asset
        )

    return all_paths


# ================= POOL TERBESAR =================

def find_max_pool(pool_data: list, asset: Asset) -> dict | None:
    asset_key = get_key(asset)
    pools_with_asset = [
        pool for pool in pool_data
        if asset_key in pool.get("tokens_str", [])
    ]
    if not pools_with_asset:
        return None
    return max(
        pools_with_asset,
        key=lambda pool: float(pool["reserves"][pool["tokens_str"].index(asset_key)]),
    )


def _estimate_hop_count(pairs: dict, source_asset: Asset, asset: Asset) -> int:
    """
    Estimasi jumlah hop minimum dari source ke asset target
    berdasarkan route string yang tersimpan di path.
    Contoh: "XLM->TOKEN" = 1 hop, "XLM->USDC->TOKEN" = 2 hop
    """
    pk = path_key(source_asset, asset)
    paths = pairs.get(pk, [])
    if not paths:
        return 1

    # Cari path dengan hop paling sedikit (paling efisien)
    min_hops = min(
        p.get("route", "").count("->")
        for p in paths
        if p.get("route")
    ) if paths else 1

    return max(min_hops, 1)


# ================= PROCESS =================

async def process(
        keypair: Keypair,
        source_asset: Asset,
        pool_data: list,
        graph: nx.MultiGraph,
) -> list:
    all_assets = get_all_asset(pool_data)

    pairs = get_chained(
        graph=graph,
        all_assets=all_assets,
        source_asset=source_asset,
    )

    # Hanya pertahankan asset yang punya setidaknya satu path dari/ke source
    filtered_assets = []
    for target in all_assets:
        has_path = any(
            pairs[path_key(source, target)] or pairs[path_key(target, source)]
            for source in TARGET_SOURCE_SWAP
            if source != target
        )
        if has_path:
            filtered_assets.append(target)
        else:
            logger.debug(f"process: skip asset tanpa path: {get_key(target)}")

    all_assets = filtered_assets

    # ===== Setup Trust Lines =====
    try:
        trader_account = HORIZON_SERVER.load_account(keypair.public_key)
        balances = [
            Asset.native() if b["asset_type"] == "native"
            else Asset(b["asset_code"], b["asset_issuer"])
            for b in trader_account.raw_data["balances"]
        ]
        not_trusted = [
            asset for asset in all_assets
            if asset not in balances and not asset.is_native()
        ]

        if not_trusted:
            builder = TransactionBuilder(
                source_account=trader_account,
                network_passphrase=NETWORK_PASSPHRASE,
                base_fee=100000,
            )
            for asset in not_trusted:
                builder.append_change_trust_op(asset)

            envelope = builder.set_timeout(TRUST_TIMEOUT_SECONDS).build()
            envelope.sign(keypair)
            response = HORIZON_SERVER.submit_transaction(envelope)
            logger.info(
                f"Trust tx berhasil: {response['hash']} ({len(not_trusted)} asset baru)"
            )
        else:
            logger.info("process: semua trust line sudah ada, skip")

    except Exception as e:
        logger.error(f"process: gagal setup trust lines: {e}")

    # ===== Susun Asset List =====
    assets_list = []
    skipped_score = 0

    for asset in all_assets:
        pool = find_max_pool(pool_data, asset)
        if pool is None:
            continue

        vol = float(pool.get("volume_usd", 0)) / PRICE_PRECISION
        liq = float(pool.get("liquidity_usd", 0)) / PRICE_PRECISION
        turnover = vol / liq if liq > 0 else 0

        # Hitung hop count minimum untuk asset ini dari source
        hop_count = _estimate_hop_count(pairs, source_asset, asset)

        # Score dengan penalty hop — path lebih panjang = score lebih kecil
        s = score_asset(liq, vol, hop_count)

        if s < MIN_SCORE_THRESHOLD:
            skipped_score += 1
            logger.debug(
                f"process: skip {get_key(asset)} "
                f"score={s} < {MIN_SCORE_THRESHOLD} (hop={hop_count})"
            )
            continue

        assets_list.append({
            "asset": to_asset_str(asset),
            "liquidity": liq,
            "volume_usd": vol,
            "pool_type": pool.get("pool_type", ""),
            "turnover": round(turnover, 6),
            "score": s,
            "hop_count": hop_count,  # Disimpan untuk keperluan debug & monitoring
        })

    # Sort by score tertinggi — worker dapat pair terbaik lebih dulu
    assets_list.sort(key=lambda x: x["score"], reverse=True)

    logger.info(
        f"process [{get_key(source_asset)}]: "
        f"{len(assets_list)} pair lolos, "
        f"{skipped_score} dibuang karena score < {MIN_SCORE_THRESHOLD} "
        f"(dari {len(all_assets)} asset)"
    )
    return assets_list


# ================= MAIN LOOP =================

async def main():
    _register_signals()
    logger.info("Bot dimulai. Tekan Ctrl+C untuk berhenti.")

    while not _shutdown_event.is_set():
        try:
            pool_data = await get_pool_data()
            if not pool_data:
                logger.warning("Pool data kosong, retry dalam 60 detik")
                await asyncio.sleep(60)
                continue

            graph = build_graph(pool_data)
            logger.info(
                f"Graph dibangun: {graph.number_of_nodes()} nodes, "
                f"{graph.number_of_edges()} edges"
            )

            tasks = [
                process(Keypair.from_secret(secret), source, pool_data, graph)
                for secret in TRADER_SECRETS
                for source in TARGET_SOURCE_SWAP
            ]

            results = await asyncio.gather(*tasks, return_exceptions=True)

            all_assets_raw = []
            for res in results:
                if isinstance(res, Exception):
                    logger.error(f"Task error: {res}")
                    continue
                if res:
                    all_assets_raw.extend(res)

            # Deduplifikasi: jika asset muncul dari beberapa source,
            # simpan yang score-nya tertinggi
            seen: dict = {}
            for item in all_assets_raw:
                key = item["asset"]
                if key not in seen or item["score"] > seen[key]["score"]:
                    seen[key] = item

            unique_assets = sorted(
                seen.values(),
                key=lambda x: x["score"],
                reverse=True,
            )

            with open("all.json", "w") as f:
                json.dump(unique_assets, f, indent=2)

            logger.info(f"Saved {len(unique_assets)} assets ke all.json (sorted by score desc)")

        except Exception as e:
            logger.error(f"main loop error: {e}", exc_info=True)

        try:
            await asyncio.wait_for(
                _shutdown_event.wait(),
                timeout=LOOP_INTERVAL_SECONDS,
            )
        except asyncio.TimeoutError:
            pass

    logger.info("Bot berhenti dengan bersih.")


if __name__ == "__main__":
    asyncio.run(main())
