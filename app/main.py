"""
FLOP Testnet Monitor — read-only local dashboard backend.

Collects public, read-only data about the FLOP Testnet every 5 seconds:
  * chain head / finalized block + watched-wallet balance via the public
    Substrate WebSocket RPC (substrate-interface, no keys, no signing),
  * compute channels from the on-chain ComputeChannel.Channels storage map,
  * faucet health (https://faucet.flop.network/health),
  * gateway info/latency (https://gateway.testnet.flop.network).

No private keys are used or accepted anywhere. Nothing is ever signed or
submitted to the chain.

Run:  .venv/bin/uvicorn app.main:app --host 127.0.0.1 --port 8050
"""

from __future__ import annotations

import asyncio
import copy
import os
import threading
import time
from collections import deque
from datetime import datetime, timezone
from decimal import Decimal, ROUND_HALF_UP, localcontext
from pathlib import Path

import httpx
from fastapi import FastAPI, Query
from fastapi.responses import FileResponse, JSONResponse

# --------------------------------------------------------------------------
# Configuration
# --------------------------------------------------------------------------

RPC_URL = os.environ.get("FLOP_RPC_URL", "wss://testnet.flop.network")
DEFAULT_WALLET = os.environ.get(
    "FLOP_WALLET", "5GoRJiFR9cJPUuceYZhX81Dcp14W7F7JXpyFFZ2Q5MzW4qsn"
)
FAUCET_HEALTH_URL = os.environ.get(
    "FLOP_FAUCET_URL", "https://faucet.flop.network/health"
)
GATEWAY_URL = os.environ.get(
    "FLOP_GATEWAY_URL", "https://gateway.testnet.flop.network"
)

POLL_INTERVAL = 5.0          # main collector cadence (seconds)
CHANNELS_INTERVAL = 45.0     # channels scan cadence (storage scan is slow)
CHANNELS_CAP = 200           # max channel entries fetched per scan
CHANNELS_DEADLINE = 75.0     # abort a channels scan after this many seconds
HTTP_TIMEOUT = 8.0
CHAIN_STALE_AFTER = 15.0     # chain data older than this is "stale"
LAG_SPIKE = 10               # indexer lag above this counts as degraded
MAX_EVENTS = 100

BASE_DIR = Path(__file__).resolve().parent
INDEX_HTML = BASE_DIR / "templates" / "index.html"
STATS_HTML = BASE_DIR / "templates" / "stats.html"
FAVICON_SVG = BASE_DIR / "static" / "favicon.svg"
FAUCET_LIMITS_URL = os.environ.get(
    "FLOP_FAUCET_LIMITS_URL", "https://faucet.flop.network/limits"
)


def now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def now_hms() -> str:
    return datetime.now(timezone.utc).strftime("%H:%M:%S")


def fmt_amount(raw: int, decimals: int) -> str:
    """Format a planck integer as a compact, human-readable token string.

    Thousand separators on the integer part, at most 4 decimal places
    (round half-up), trailing zeros in the fraction trimmed:
    "7.3078", "78,003,676.8144", "0". Exact planck values remain
    available separately via the *_raw fields in the JSON payloads.
    """
    with localcontext() as ctx:
        ctx.prec = 60  # headroom so quantize never overflows on huge supplies
        q = Decimal(raw) / (Decimal(10) ** decimals)
        q = q.quantize(Decimal("0.0001"), rounding=ROUND_HALF_UP)
    s = format(q, ",f")
    if "." in s:
        s = s.rstrip("0").rstrip(".")
    return s or "0"


def humanize_status(raw: str) -> str:
    return raw.replace("_", " ").strip().capitalize() if raw else "Unknown"


def jsonable(value, depth: int = 0):
    """Convert scalecodec / arbitrary values into JSON-safe plain data."""
    if depth > 6:
        return str(value)
    if value is None or isinstance(value, (bool, str, float)):
        return value
    if isinstance(value, int):
        # JSON numbers lose precision in JS beyond 2^53; keep those as strings
        return value if abs(value) < 2**53 else str(value)
    if isinstance(value, dict):
        return {str(k): jsonable(v, depth + 1) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [jsonable(v, depth + 1) for v in value]
    if isinstance(value, (bytes, bytearray)):
        return "0x" + bytes(value).hex()
    if hasattr(value, "value"):
        return jsonable(value.value, depth + 1)
    return str(value)


# --------------------------------------------------------------------------
# Shared state
# --------------------------------------------------------------------------


def _empty_stats() -> dict:
    """The /api/stats payload shape, before any stats collection ran."""
    return {
        "updated_at": None,
        "chain": {"head": None, "finalized": None},
        "accounts": {"total": None, "partial": False},
        "issuance": {"formatted": None, "symbol": "FLOP"},
        "channels": {
            "total": None,
            "active_sample": None,
            "unique_miners_sample": None,
            "unique_agents_sample": None,
            "sample_size": 0,
        },
        "models": {"count": None, "total_capacity_tpm": None, "items": []},
        "gateway": {
            "status": None,
            "version": None,
            "uptime_seconds": None,
            "dependencies_ok": None,
            "network_status": None,
        },
        "faucet_economy": {
            "balance_formatted": None,
            "daily_cap": {
                "limit": None,
                "used": None,
                "remaining": None,
                "percent_used": None,
                "next_free_at": None,
            },
            "grants": {"anonymous": None, "linked": None, "agent": None},
        },
    }


class State:
    def __init__(self) -> None:
        self.lock = threading.Lock()
        self.wallet_address = DEFAULT_WALLET
        self.events: deque = deque(maxlen=MAX_EVENTS)
        self.snapshot: dict = {
            "updated_at": None,
            "overall_status": "Down",
            "chain": {
                "name": None,
                "head": None,
                "finalized": None,
                "finality_lag": None,
                "connected": False,
                "stale": True,
            },
            "wallet": {
                "address": DEFAULT_WALLET,
                "free": None,
                "reserved": None,
                "total": None,
                "free_raw": None,
                "reserved_raw": None,
                "symbol": "FLOP",
                "stale": True,
            },
            "channels": [],
            "channels_meta": {
                "count": 0,
                "scanned": 0,
                "capped": False,
                "by_state": {},
                "stale": True,
                "last_scan_at": None,
                "note": "Initial channels scan has not completed yet.",
            },
            "services": {
                "faucet": {"ok": False},
                "gateway": {"ok": False},
            },
            "events": [],
        }
        # previous values used for change detection
        self.prev: dict = {}
        # Network-stats snapshot (see collect_stats); refreshed lazily,
        # at most every STATS_TTL seconds, never on the request hot path.
        self.stats_snapshot: dict = _empty_stats()
        self.stats_updated_monotonic: float = 0.0

    def add_event(self, category: str, message: str) -> None:
        self.events.appendleft(
            {"time": now_hms(), "at": now_iso(), "category": category,
             "message": message}
        )

    def publish_events(self) -> None:
        self.snapshot["events"] = list(self.events)


STATE = State()


def log_change(category: str, key: str, new, fmt=lambda v: str(v)) -> None:
    """Append an event when a tracked value changes (not on first sight)."""
    old = STATE.prev.get(key, _MISSING)
    if old is not _MISSING and old != new:
        STATE.add_event(category, f"{key}: {fmt(old)} -> {fmt(new)}")
    STATE.prev[key] = new


class _Missing:
    pass


_MISSING = _Missing()


# --------------------------------------------------------------------------
# Chain collection (sync substrate-interface, always run via to_thread)
# --------------------------------------------------------------------------


class ChainClient:
    """Persistent SubstrateInterface with reconnect/backoff, lock-guarded."""

    def __init__(self, url: str) -> None:
        self.url = url
        self._conn = None
        self._lock = threading.Lock()
        self._failures = 0
        self.decimals = 18
        self.symbol = "FLOP"

    def _connect(self):
        from substrateinterface import SubstrateInterface

        self._conn = SubstrateInterface(url=self.url)
        try:
            props = self._conn.rpc_request("system_properties", [])["result"]
            self.symbol = props.get("tokenSymbol") or self.symbol
            dec = props.get("tokenDecimals")
            if isinstance(dec, list):
                dec = dec[0] if dec else None
            if isinstance(dec, int):
                self.decimals = dec
        except Exception:
            pass
        self._failures = 0
        return self._conn

    def _drop(self):
        try:
            if self._conn is not None:
                self._conn.ws.close()
        except Exception:
            pass
        self._conn = None
        self._failures += 1

    def call(self, fn):
        """Run fn(conn) with one reconnect retry; raises on total failure."""
        with self._lock:
            last_exc = None
            for _ in range(2):
                try:
                    if self._conn is None:
                        self._connect()
                    return fn(self._conn)
                except Exception as exc:  # websocket drop, RPC error, ...
                    last_exc = exc
                    self._drop()
                    time.sleep(min(2.0 * self._failures, 6.0))
            raise last_exc


CHAIN = ChainClient(RPC_URL)
# Separate connection for the slow channels scan so it never blocks
# head/balance calls on the main connection.
CHANNELS_CHAIN = ChainClient(RPC_URL)
# Separate connection again for network-stats key counting, which can
# page through tens of thousands of storage keys.
STATS_CHAIN = ChainClient(RPC_URL)


def fetch_chain_and_balance(wallet: str) -> dict:
    def _fn(s):
        head = s.get_block_number(None)
        fin_hash = s.rpc_request("chain_getFinalizedHead", [])["result"]
        finalized = s.get_block_number(fin_hash)
        name = None
        try:
            name = s.rpc_request("system_chain", [])["result"]
        except Exception:
            pass
        acct = s.query("System", "Account", params=[wallet])
        data = acct.value.get("data", {}) if acct and acct.value else {}
        free = int(data.get("free", 0))
        reserved = int(data.get("reserved", 0))
        return {
            "name": name,
            "head": head,
            "finalized": finalized,
            "free": free,
            "reserved": reserved,
        }

    return CHAIN.call(_fn)


def fetch_balance(wallet: str) -> dict:
    def _fn(s):
        acct = s.query("System", "Account", params=[wallet])
        data = acct.value.get("data", {}) if acct and acct.value else {}
        return {"free": int(data.get("free", 0)),
                "reserved": int(data.get("reserved", 0))}

    return CHAIN.call(_fn)


def state_name(raw_state) -> str:
    """Channel state may decode as a plain string or an enum dict."""
    if isinstance(raw_state, dict):
        if not raw_state:
            return "Unknown"
        return str(next(iter(raw_state.keys())))
    if raw_state is None:
        return "Unknown"
    return str(raw_state)


def serialize_channel(key, value) -> dict:
    raw = jsonable(value.value if hasattr(value, "value") else value)
    if not isinstance(raw, dict):
        raw = {"value": raw}
    key_val = key.value if hasattr(key, "value") else key
    channel_id = key_val if isinstance(key_val, str) else jsonable(key_val)

    escrow_raw = raw.get("escrow")
    escrow_int = None
    if isinstance(escrow_raw, int):
        escrow_int = escrow_raw
    elif isinstance(escrow_raw, str) and escrow_raw.lstrip("-").isdigit():
        escrow_int = int(escrow_raw)  # jsonable() stringifies big ints
    entry = {
        "id": channel_id,
        "state": state_name(raw.get("state")),
        "agent": raw.get("agent"),
        "miner": raw.get("miner"),
        "model_hash": raw.get("model_hash"),
        "precision": raw.get("precision"),
        "escrow": (
            fmt_amount(escrow_int, CHAIN.decimals)
            if escrow_int is not None
            else None
        ),
        "escrow_raw": str(escrow_raw) if escrow_raw is not None else None,
        "opened_at": raw.get("opened_at"),
        "last_attested_at": raw.get("last_attested_at"),
        "locked_compute_consumed": raw.get("locked_compute_consumed"),
        "raw": raw,
    }
    return entry


def scan_channels() -> dict:
    """Iterate ComputeChannel.Channels (slow!) with cap + deadline."""

    def _fn(s):
        entries = []
        capped = False
        started = time.time()
        for key, value in s.query_map(
            "ComputeChannel", "Channels", page_size=100
        ):
            entries.append(serialize_channel(key, value))
            if len(entries) >= CHANNELS_CAP:
                capped = True
                break
            if time.time() - started > CHANNELS_DEADLINE:
                capped = True
                break
        return {"entries": entries, "capped": capped}

    return CHANNELS_CHAIN.call(_fn)


# --------------------------------------------------------------------------
# Network-stats chain collection (key counting; sync, run via to_thread)
# --------------------------------------------------------------------------

STATS_ACCOUNTS_TIMEBOX = 25.0    # System.Account is huge; partial is OK
STATS_CHANNELS_TIMEBOX = 30.0
KEYS_PAGE_SIZE = 1000            # node-enforced maximum for getKeysPaged


def _map_prefix(module: str, storage: str) -> str:
    """Storage-map key prefix: twox128(module) ++ twox128(storage)."""
    from substrateinterface.utils.hasher import xxh128

    return "0x" + (xxh128(module.encode()) + xxh128(storage.encode())).hex()


def _count_map_keys(s, module: str, storage: str, timebox: float):
    """Count ALL keys of a storage map via state_getKeysPaged.

    Keys only — no values are fetched or decoded. Returns
    (count, partial): partial is True when the timebox cut the count
    short, in which case count is a lower bound.
    """
    prefix = _map_prefix(module, storage)
    count = 0
    start = None
    partial = False
    deadline = time.time() + timebox
    while True:
        result = s.rpc_request(
            "state_getKeysPaged", [prefix, KEYS_PAGE_SIZE, start]
        )["result"]
        count += len(result)
        if len(result) < KEYS_PAGE_SIZE:
            break
        start = result[-1]
        if time.time() > deadline:
            partial = True
            break
    return count, partial


def fetch_network_stats() -> dict:
    """Account/channel key counts + total issuance (slow: tens of seconds)."""

    def _fn(s):
        accounts, accounts_partial = _count_map_keys(
            s, "System", "Account", STATS_ACCOUNTS_TIMEBOX
        )
        channels_total, _ = _count_map_keys(
            s, "ComputeChannel", "Channels", STATS_CHANNELS_TIMEBOX
        )
        iss = s.query("Balances", "TotalIssuance")
        issuance_raw = (
            int(iss.value)
            if iss is not None and iss.value is not None
            else None
        )
        return {
            "accounts": accounts,
            "accounts_partial": accounts_partial,
            "channels_total": channels_total,
            "issuance_raw": issuance_raw,
        }

    return STATS_CHAIN.call(_fn)


# --------------------------------------------------------------------------
# Services collection (async httpx)
# --------------------------------------------------------------------------


def _http_proxy() -> str | None:
    # Proxy handling: pass an explicit proxy URL from the environment (if
    # any) with trust_env=False. Some environments export a no_proxy list
    # that httpx's env parsing chokes on, and ambient proxy settings must
    # not silently break collection; with no proxy env this is a direct
    # connection, as expected on a normal machine.
    return (
        os.environ.get("HTTPS_PROXY")
        or os.environ.get("https_proxy")
        or os.environ.get("HTTP_PROXY")
        or os.environ.get("http_proxy")
        or None
    )


async def fetch_faucet(client: httpx.AsyncClient) -> dict:
    started = time.perf_counter()
    try:
        resp = await client.get(FAUCET_HEALTH_URL)
        latency = round((time.perf_counter() - started) * 1000)
        body = resp.json()
        deps = body.get("dependencies", {}) or {}
        indexer = (deps.get("indexer", {}) or {}).get("details", {}) or {}
        funding = deps.get("funding", {}) or {}
        funding_faucet = (funding.get("faucet", {}) or {}).get("status")
        decimals = body.get("decimals", 18)
        try:
            free_raw = int(body.get("freeBalanceRaw", 0))
        except (TypeError, ValueError):
            free_raw = 0
        try:
            min_raw = int(body.get("minBalanceRaw", 0))
        except (TypeError, ValueError):
            min_raw = 0

        if free_raw <= min_raw:
            label = "Empty"
        elif funding_faucet == "open":
            label = "Open"
        elif funding_faucet:
            label = humanize_status(funding_faucet)
        else:
            label = "Unknown"

        return {
            "ok": resp.status_code == 200,
            "http_status": resp.status_code,
            "latency_ms": latency,
            "status": body.get("status"),
            "ready": body.get("ready"),
            "live": body.get("live"),
            "connected": body.get("connected"),
            "label": label,
            "funding_status": funding_faucet,
            "signer_ok": (deps.get("signer", {}) or {}).get("ok"),
            "signer": body.get("signer"),
            "indexer_ok": (deps.get("indexer", {}) or {}).get("ok"),
            "indexer_lag": indexer.get("lagBlocks"),
            "indexed_head": indexer.get("indexedHead"),
            "chain_head": indexer.get("chainHead"),
            "balance": fmt_amount(free_raw, decimals),
            "balance_raw": str(free_raw),
            "min_balance": fmt_amount(min_raw, decimals),
            "version": (body.get("image", {}) or {}).get("version"),
            "error": None,
        }
    except Exception as exc:
        return {
            "ok": False,
            "http_status": None,
            "latency_ms": round((time.perf_counter() - started) * 1000),
            "status": None,
            "ready": None,
            "label": "Unreachable",
            "error": f"{type(exc).__name__}: {exc}",
        }


async def fetch_gateway(client: httpx.AsyncClient) -> dict:
    started = time.perf_counter()
    try:
        resp = await client.get(GATEWAY_URL)
        latency = round((time.perf_counter() - started) * 1000)
        name = version = None
        try:
            body = resp.json()
            name = body.get("name")
            version = body.get("version")
        except Exception:
            pass
        return {
            "ok": resp.status_code == 200,
            "http_status": resp.status_code,
            "latency_ms": latency,
            "name": name,
            "version": version,
            "error": None,
        }
    except Exception as exc:
        return {
            "ok": False,
            "http_status": None,
            "latency_ms": round((time.perf_counter() - started) * 1000),
            "name": None,
            "version": None,
            "error": f"{type(exc).__name__}: {exc}",
        }


# --------------------------------------------------------------------------
# Collectors
# --------------------------------------------------------------------------

_last_chain_ok_at: float = 0.0


async def collect_main_cycle() -> None:
    global _last_chain_ok_at
    wallet = STATE.wallet_address

    chain_result = None
    chain_error = None
    try:
        chain_result = await asyncio.to_thread(fetch_chain_and_balance, wallet)
        _last_chain_ok_at = time.time()
    except Exception as exc:
        chain_error = f"{type(exc).__name__}: {exc}"

    # Proxy handling: see _http_proxy().
    proxy = _http_proxy()
    async with httpx.AsyncClient(
        timeout=HTTP_TIMEOUT, trust_env=False, proxy=proxy
    ) as client:
        faucet, gateway = await asyncio.gather(
            fetch_faucet(client), fetch_gateway(client)
        )

    snap = STATE.snapshot

    # --- chain + wallet ---
    chain_stale = (time.time() - _last_chain_ok_at) > CHAIN_STALE_AFTER \
        if _last_chain_ok_at else True
    if chain_result is not None:
        head = chain_result["head"]
        finalized = chain_result["finalized"]
        snap["chain"].update(
            {
                "name": chain_result.get("name") or snap["chain"].get("name"),
                "head": head,
                "finalized": finalized,
                "finality_lag": (
                    head - finalized
                    if isinstance(head, int) and isinstance(finalized, int)
                    else None
                ),
                "connected": True,
                "stale": False,
                "error": None,
            }
        )
        dec = CHAIN.decimals
        free = chain_result["free"]
        reserved = chain_result["reserved"]
        new_balance = fmt_amount(free, dec)
        log_change("wallet", "Wallet balance (FLOP)", new_balance)
        if STATE.wallet_address == wallet:
            snap["wallet"].update(
                {
                    "address": wallet,
                    "free": new_balance,
                    "reserved": fmt_amount(reserved, dec),
                    "total": fmt_amount(free + reserved, dec),
                    "free_raw": str(free),
                    "reserved_raw": str(reserved),
                    "symbol": CHAIN.symbol,
                    "stale": False,
                }
            )
    else:
        snap["chain"].update(
            {"connected": False, "stale": True, "error": chain_error}
        )
        snap["wallet"]["stale"] = True

    # --- services ---
    old_faucet = snap["services"].get("faucet", {})
    old_gateway = snap["services"].get("gateway", {})
    snap["services"]["faucet"] = faucet
    snap["services"]["gateway"] = gateway

    log_change("faucet", "Faucet status", faucet.get("status"))
    log_change("faucet", "Faucet funding", faucet.get("label"))
    log_change(
        "gateway",
        "Gateway reachability",
        "up" if gateway.get("ok") else "down",
    )
    lag = faucet.get("indexer_lag")
    if isinstance(lag, int):
        prev_lag = STATE.prev.get("indexer_lag")
        if isinstance(prev_lag, int) and prev_lag <= LAG_SPIKE < lag:
            STATE.add_event(
                "faucet", f"Indexer lag spike: {prev_lag} -> {lag} blocks"
            )
        STATE.prev["indexer_lag"] = lag
    if old_faucet.get("ok") != faucet.get("ok"):
        if STATE.prev.get("seen_faucet"):
            STATE.add_event(
                "faucet",
                "Faucet endpoint became "
                + ("reachable" if faucet.get("ok") else "unreachable"),
            )
    STATE.prev["seen_faucet"] = True
    if old_gateway.get("ok") != gateway.get("ok") and STATE.prev.get(
        "seen_gateway"
    ):
        STATE.add_event(
            "gateway",
            "Gateway became "
            + ("reachable" if gateway.get("ok") else "unreachable"),
        )
    STATE.prev["seen_gateway"] = True

    # --- overall status ---
    chain_ok = snap["chain"]["connected"] and not chain_stale
    faucet_ok = bool(faucet.get("ok"))
    gateway_ok = bool(gateway.get("ok"))

    if not chain_ok and not faucet_ok and not gateway_ok:
        overall = "Down"
    elif (
        not chain_ok
        or not faucet_ok
        or not gateway_ok
        or faucet.get("status") != "ok"
        or faucet.get("ready") is not True
        or (isinstance(lag, int) and lag > LAG_SPIKE)
    ):
        overall = "Degraded"
    else:
        overall = "Online"

    log_change("status", "Overall status", overall)
    snap["overall_status"] = overall
    snap["updated_at"] = now_iso()
    STATE.publish_events()


async def collector_loop() -> None:
    STATE.add_event("status", "Collector started")
    while True:
        try:
            await collect_main_cycle()
        except Exception as exc:  # never let the loop die
            STATE.add_event(
                "status", f"Collector cycle error: {type(exc).__name__}: {exc}"
            )
            STATE.publish_events()
        await asyncio.sleep(POLL_INTERVAL)


async def channels_loop() -> None:
    while True:
        try:
            result = await asyncio.to_thread(scan_channels)
            entries = result["entries"]
            by_state: dict = {}
            for e in entries:
                by_state[e.get("state") or "Unknown"] = (
                    by_state.get(e.get("state") or "Unknown", 0) + 1
                )
            # Non-closed (active) channels first, then newest first.
            entries.sort(
                key=lambda e: (
                    1 if (e.get("state") in ("Closed", "Cancelled", "Expired"))
                    else 0,
                    -(e.get("opened_at") or 0),
                )
            )
            active = sum(
                v for k, v in by_state.items()
                if k not in ("Closed", "Cancelled", "Expired")
            )
            log_change("channels", "Active channel count", active)
            log_change("channels", "Total channel count", len(entries))
            STATE.snapshot["channels"] = entries
            STATE.snapshot["channels_meta"] = {
                "count": active,
                "total": len(entries),
                "scanned": len(entries),
                "capped": result["capped"],
                "by_state": by_state,
                "stale": False,
                "last_scan_at": now_iso(),
                "note": (
                    "Live from on-chain ComputeChannel.Channels storage."
                    + (
                        f" Scan capped at {CHANNELS_CAP} entries."
                        if result["capped"]
                        else ""
                    )
                ),
            }
            STATE.publish_events()
        except Exception as exc:
            meta = STATE.snapshot["channels_meta"]
            meta["stale"] = True
            meta["note"] = (
                f"Last channels scan failed ({type(exc).__name__}: {exc}); "
                "showing last good data."
            )
            STATE.publish_events()
        await asyncio.sleep(CHANNELS_INTERVAL)


# --------------------------------------------------------------------------
# Network stats collection (/api/stats)
# --------------------------------------------------------------------------
# Stats are expensive (a full System.Account key count alone can take
# ~25 s), so they live in their own cached snapshot, refreshed at most
# every STATS_TTL seconds and never synchronously on the request path
# beyond a short bounded wait.

STATS_TTL = 120.0
STATS_HTTP_TIMEOUT = 15.0
_stats_task: asyncio.Task | None = None


def _swallow_task_exception(task: asyncio.Task) -> None:
    """Retrieve a background task's exception so asyncio doesn't log it
    as 'never retrieved'."""
    if not task.cancelled():
        task.exception()


async def fetch_gateway_models(client: httpx.AsyncClient) -> dict:
    try:
        resp = await client.get(GATEWAY_URL.rstrip("/") + "/v1/models")
        body = resp.json()
        items = []
        total_tpm = 0
        for m in body.get("data", []) or []:
            if not isinstance(m, dict):
                continue
            tpm = (m.get("x-flop") or {}).get("capacity_tpm")
            if isinstance(tpm, (int, float)):
                total_tpm += int(tpm)
            items.append(
                {
                    "id": m.get("id"),
                    "name": m.get("name") or m.get("id"),
                    "context_length": m.get("context_length"),
                    "capacity_tpm": tpm,
                }
            )
        return {
            "count": len(items),
            "total_capacity_tpm": total_tpm,
            "items": items,
        }
    except Exception:
        return {"count": None, "total_capacity_tpm": None, "items": []}


async def fetch_gateway_health(client: httpx.AsyncClient) -> dict:
    try:
        resp = await client.get(GATEWAY_URL.rstrip("/") + "/health")
        body = resp.json()
        deps = body.get("dependencies") or {}
        deps_ok = (
            all(bool((d or {}).get("ok")) for d in deps.values())
            if deps
            else None
        )
        return {
            "status": body.get("status"),
            "version": body.get("version"),
            "uptime_seconds": body.get("uptime_seconds"),
            "dependencies_ok": deps_ok,
            "network_status": (body.get("network") or {}).get("status"),
        }
    except Exception:
        return {
            "status": None,
            "version": None,
            "uptime_seconds": None,
            "dependencies_ok": None,
            "network_status": None,
        }


def _flop_str_to_float(value) -> float | None:
    try:
        return float(value)
    except (TypeError, ValueError):
        return None


async def fetch_faucet_limits(client: httpx.AsyncClient) -> dict:
    empty = {
        "daily_cap": {
            "limit": None,
            "used": None,
            "remaining": None,
            "percent_used": None,
            "next_free_at": None,
        },
        "grants": {"anonymous": None, "linked": None, "agent": None},
    }
    try:
        resp = await client.get(FAUCET_LIMITS_URL)
        body = resp.json()
        f = body.get("faucet") or {}
        cap = f.get("dailyCap") or {}
        limit = _flop_str_to_float(cap.get("limitFlop"))
        used = _flop_str_to_float(cap.get("usedFlop"))
        percent_used = (
            round(used / limit * 100, 1)
            if limit and used is not None
            else None
        )
        return {
            "daily_cap": {
                "limit": cap.get("limitFlop"),
                "used": cap.get("usedFlop"),
                "remaining": cap.get("remainingFlop"),
                "percent_used": percent_used,
                "next_free_at": cap.get("nextFreeAt"),
            },
            "grants": {
                "anonymous": (f.get("anonymous") or {}).get("grantFlop"),
                "linked": (f.get("linked") or {}).get("baseFlop"),
                "agent": (f.get("agent") or {}).get("grantFlop"),
            },
        }
    except Exception:
        return empty


async def collect_stats() -> None:
    """One full network-stats collection pass; updates STATE.stats_snapshot.

    Sections fail independently: a section that fails keeps its previous
    values rather than blanking the page.
    """
    old = STATE.stats_snapshot
    stats = copy.deepcopy(old)

    # --- chain-derived numbers (slow; own connection, own thread) ---
    try:
        chain_part = await asyncio.to_thread(fetch_network_stats)
    except Exception:
        chain_part = None
    if chain_part is not None:
        stats["accounts"] = {
            "total": chain_part["accounts"],
            "partial": chain_part["accounts_partial"],
        }
        stats["channels"]["total"] = chain_part["channels_total"]
        if chain_part["issuance_raw"] is not None:
            stats["issuance"] = {
                "formatted": fmt_amount(
                    chain_part["issuance_raw"], STATS_CHAIN.decimals
                ),
                "symbol": STATS_CHAIN.symbol,
            }

    # --- public HTTP APIs ---
    async with httpx.AsyncClient(
        timeout=STATS_HTTP_TIMEOUT, trust_env=False, proxy=_http_proxy()
    ) as client:
        models, gw_health, limits = await asyncio.gather(
            fetch_gateway_models(client),
            fetch_gateway_health(client),
            fetch_faucet_limits(client),
        )
    if models.get("count") is not None:
        stats["models"] = models
    if gw_health.get("status") is not None:
        stats["gateway"] = gw_health
    if limits["daily_cap"].get("limit") is not None:
        stats["faucet_economy"]["daily_cap"] = limits["daily_cap"]
        stats["faucet_economy"]["grants"] = limits["grants"]

    # --- faucet balance: from the main snapshot's /health fetch ---
    faucet_balance = (STATE.snapshot.get("services") or {}).get(
        "faucet", {}
    ).get("balance")
    if faucet_balance is None:
        try:
            async with httpx.AsyncClient(
                timeout=HTTP_TIMEOUT, trust_env=False, proxy=_http_proxy()
            ) as client:
                faucet_balance = (await fetch_faucet(client)).get("balance")
        except Exception:
            faucet_balance = None
    if faucet_balance is not None:
        stats["faucet_economy"]["balance_formatted"] = faucet_balance

    # --- sample-based channel stats from the latest capped scan ---
    entries = STATE.snapshot.get("channels") or []
    if entries:
        stats["channels"]["active_sample"] = sum(
            1 for e in entries if e.get("state") in ("Open", "PendingAck")
        )
        stats["channels"]["unique_miners_sample"] = len(
            {e.get("miner") for e in entries if e.get("miner")}
        )
        stats["channels"]["unique_agents_sample"] = len(
            {e.get("agent") for e in entries if e.get("agent")}
        )
        stats["channels"]["sample_size"] = len(entries)

    # --- chain head/finalized, reused from the main snapshot ---
    chain = STATE.snapshot.get("chain") or {}
    stats["chain"] = {
        "head": chain.get("head"),
        "finalized": chain.get("finalized"),
    }

    stats["updated_at"] = now_iso()
    STATE.stats_snapshot = stats
    STATE.stats_updated_monotonic = time.monotonic()


async def _refresh_stats_if_stale(max_wait: float = 0.0) -> None:
    """Start a stats refresh if the cache is older than STATS_TTL.

    With max_wait > 0, waits up to that long for the refresh to finish;
    either way the caller then serves whatever cache exists.
    """
    global _stats_task
    fresh = (
        STATE.stats_snapshot.get("updated_at") is not None
        and (time.monotonic() - STATE.stats_updated_monotonic) < STATS_TTL
    )
    if fresh:
        return
    if _stats_task is None or _stats_task.done():
        _stats_task = asyncio.create_task(collect_stats())
        _stats_task.add_done_callback(_swallow_task_exception)
    if max_wait > 0:
        try:
            await asyncio.wait_for(
                asyncio.shield(_stats_task), timeout=max_wait
            )
        except Exception:
            pass


async def stats_loop() -> None:
    """Local-mode background refresher (serverless uses the lazy path)."""
    while True:
        try:
            await _refresh_stats_if_stale()
        except Exception:
            pass
        await asyncio.sleep(30)


# --------------------------------------------------------------------------
# FastAPI app
# --------------------------------------------------------------------------

app = FastAPI(title="FLOP Testnet Monitor", docs_url=None, redoc_url=None)


# --------------------------------------------------------------------------
# --------------------------------------------------------------------------
# Cold-start resilience (serverless)
# --------------------------------------------------------------------------
# On a long-lived local process the background collectors fill the snapshot
# within seconds of startup. On serverless (Vercel) there is no guarantee a
# background task ever runs before the first request, so if no collection
# cycle has completed on this instance yet, /api/status kicks one off as a
# background task and waits for it for at most COLD_START_WAIT seconds. If
# it isn't done by then the request returns the current (possibly partial)
# snapshot anyway — the task keeps running, so the next poll is warm. A
# request therefore never blocks longer than ~7 seconds in total.

COLD_START_WAIT = 6.0
REQUEST_BUDGET = 7.0
_cold_start_task: asyncio.Task | None = None


async def _ensure_first_collection() -> None:
    global _cold_start_task
    if STATE.snapshot.get("updated_at") is not None:
        return
    if _cold_start_task is None or _cold_start_task.done():
        _cold_start_task = asyncio.create_task(collect_main_cycle())
        _cold_start_task.add_done_callback(_swallow_task_exception)
    try:
        await asyncio.wait_for(
            asyncio.shield(_cold_start_task), timeout=COLD_START_WAIT
        )
    except Exception:
        # Timed out or failed: respond with whatever snapshot exists
        # rather than hanging the request; the next request retries.
        pass


@app.on_event("startup")
async def _startup() -> None:
    asyncio.create_task(collector_loop())
    asyncio.create_task(channels_loop())
    asyncio.create_task(stats_loop())


@app.get("/")
async def index():
    return FileResponse(INDEX_HTML, media_type="text/html")


@app.get("/favicon.svg")
async def favicon():
    return FileResponse(FAVICON_SVG, media_type="image/svg+xml")


@app.get("/stats")
async def stats_page():
    return FileResponse(STATS_HTML, media_type="text/html")


@app.get("/api/stats")
async def stats_api():
    # Refresh only if the cache is older than STATS_TTL, and never wait
    # longer than ~10 s for it — otherwise serve the cache as-is.
    await _refresh_stats_if_stale(max_wait=10.0)
    return JSONResponse(
        copy.deepcopy(STATE.stats_snapshot),
        headers={
            "Cache-Control": (
                "public, s-maxage=30, stale-while-revalidate=60"
            )
        },
    )


@app.get("/api/status")
async def status(wallet: str | None = Query(default=None)):
    started = time.monotonic()
    await _ensure_first_collection()
    if wallet and wallet != STATE.wallet_address:
        STATE.wallet_address = wallet
        STATE.snapshot["wallet"] = {
            **STATE.snapshot["wallet"],
            "address": wallet,
            "stale": True,
        }
        STATE.add_event("wallet", f"Watched wallet changed to {wallet}")
        STATE.publish_events()
        # Fetch the new wallet's balance promptly instead of waiting
        # for the next collector cycle, within the request budget.
        try:
            remaining = REQUEST_BUDGET - (time.monotonic() - started)
            bal = await asyncio.wait_for(
                asyncio.to_thread(fetch_balance, wallet),
                timeout=max(0.5, min(5.0, remaining)),
            )
            dec = CHAIN.decimals
            free, reserved = bal["free"], bal["reserved"]
            if STATE.wallet_address == wallet:
                STATE.snapshot["wallet"].update(
                    {
                        "address": wallet,
                        "free": fmt_amount(free, dec),
                        "reserved": fmt_amount(reserved, dec),
                        "total": fmt_amount(free + reserved, dec),
                        "free_raw": str(free),
                        "reserved_raw": str(reserved),
                        "symbol": CHAIN.symbol,
                        "stale": False,
                    }
                )
        except Exception:
            pass  # next collector cycle will fill it in
    return JSONResponse(
        copy.deepcopy(STATE.snapshot),
        headers={
            "Cache-Control": "public, s-maxage=5, stale-while-revalidate=25"
        },
    )
