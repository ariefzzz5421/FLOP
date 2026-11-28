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
from decimal import Decimal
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
FAVICON_SVG = BASE_DIR / "static" / "favicon.svg"


def now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def now_hms() -> str:
    return datetime.now(timezone.utc).strftime("%H:%M:%S")


def fmt_amount(raw: int, decimals: int) -> str:
    """Format a planck integer as a plain decimal token string."""
    q = Decimal(raw) / (Decimal(10) ** decimals)
    s = format(q, "f")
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
# Services collection (async httpx)
# --------------------------------------------------------------------------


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

    # Proxy handling: pass an explicit proxy URL from the environment (if
    # any) with trust_env=False. Some environments export a no_proxy list
    # that httpx's env parsing chokes on, and ambient proxy settings must
    # not silently break collection; with no proxy env this is a direct
    # connection, as expected on a normal machine.
    proxy = (
        os.environ.get("HTTPS_PROXY")
        or os.environ.get("https_proxy")
        or os.environ.get("HTTP_PROXY")
        or os.environ.get("http_proxy")
        or None
    )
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
# FastAPI app
# --------------------------------------------------------------------------

app = FastAPI(title="FLOP Testnet Monitor", docs_url=None, redoc_url=None)


# --------------------------------------------------------------------------
# Cold-start resilience (serverless)
# --------------------------------------------------------------------------
# On a long-lived local process the background collectors fill the snapshot
# within seconds of startup. On serverless (Vercel) there is no guarantee a
# background task ever runs before the first request, so if no collection
# cycle has completed on this instance yet, /api/status performs ONE bounded
# synchronous collection pass (chain + services; the slow channels scan
# stays lazy) before responding. Warm instances skip this entirely.

COLD_START_TIMEOUT = 25.0
_cold_start_lock = asyncio.Lock()


async def _ensure_first_collection() -> None:
    if STATE.snapshot.get("updated_at") is not None:
        return
    async with _cold_start_lock:
        if STATE.snapshot.get("updated_at") is not None:
            return
        try:
            await asyncio.wait_for(
                collect_main_cycle(), timeout=COLD_START_TIMEOUT
            )
        except Exception:
            # Timed out or failed: respond with whatever snapshot exists
            # rather than hanging the request; the next request retries.
            pass


@app.on_event("startup")
async def _startup() -> None:
    asyncio.create_task(collector_loop())
    asyncio.create_task(channels_loop())


@app.get("/")
async def index():
    return FileResponse(INDEX_HTML, media_type="text/html")


@app.get("/favicon.svg")
async def favicon():
    return FileResponse(FAVICON_SVG, media_type="image/svg+xml")


@app.get("/api/status")
async def status(wallet: str | None = Query(default=None)):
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
        # for the next collector cycle.
        try:
            bal = await asyncio.wait_for(
                asyncio.to_thread(fetch_balance, wallet), timeout=12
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
    return JSONResponse(copy.deepcopy(STATE.snapshot))
