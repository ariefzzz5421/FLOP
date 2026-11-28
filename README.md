# FLOP Testnet Monitor

A **read-only**, local, real-time dashboard for the FLOP Testnet. It uses only
public endpoints — **no private keys, no signing, no transactions** — and runs
entirely on your machine at `http://127.0.0.1:8050`.

## What it shows

| Card | Data |
| --- | --- |
| **Chain** | Latest head block, finalized block, and finality lag (head − finalized) from the Substrate RPC |
| **Watched wallet** | Free / reserved / total balance of a configurable SS58 address (`System.Account`) |
| **Faucet** | Health of `faucet.flop.network`: funding label (Open / Empty / e.g. *Daily cap reached*), faucet balance, signer status, indexer lag (indexed head vs chain head), latency |
| **Gateway** | `gateway.testnet.flop.network` reachability, name, version, latency |
| **Compute channels** | Channels stored on-chain in the `ComputeChannel.Channels` storage map — state, miner, model hash, escrow, opened-at block |
| **Event log** | Meaningful changes only: status transitions, faucet funding changes, balance changes, indexer-lag spikes (> 10 blocks), channel count changes, gateway up/down |

The page auto-refreshes every **5 seconds** from the backend's cached snapshot
(the UI never talks to the chain directly).

## Data sources

- **Substrate WebSocket RPC** — `wss://testnet.flop.network` via
  [`substrate-interface`](https://github.com/polkascan/py-substrate-interface)
  (public, unauthenticated, read-only queries only).
- **Faucet health** — `GET https://faucet.flop.network/health`
- **Gateway** — `GET https://gateway.testnet.flop.network`

## Network stats page

A second page at [`/stats`](http://127.0.0.1:8050/stats) (backed by
`GET /api/stats`) shows network-wide numbers: how many accounts exist
on-chain (counted from `System.Account` storage keys — if the count hits
its time budget, a flagged *partial* lower bound is shown), total FLOP
issuance, the total number of compute channels plus active / unique-miner /
unique-agent counts from the latest channel sample, the gateway's served
models and their total capacity (TPM, from `/v1/models`), gateway health
(`/health`), and the faucet economy (balance and daily-cap usage from
`/limits`, including grant sizes). Stats collection is expensive, so it is
cached server-side and refreshed at most every ~2 minutes.

## Amount formatting

Token amounts are displayed compactly: thousand separators and at most 4
decimal places, e.g. `7.3078` and `78,003,676.8144`. The exact planck
values remain available in the `*_raw` fields of the JSON APIs.

## Overall status logic

- **Down** — chain unreachable **and** faucet **and** gateway failing.
- **Degraded** — any component failing or stale, **or** the faucet reports a
  status other than `ok`, **or** the faucet is not `ready`, **or** the faucet
  indexer lag is greater than 10 blocks.
- **Online** — everything fresh and healthy.

> Note: the faucet frequently reports `status: "degraded"` / `ready: false`
> (e.g. when its daily funding cap is reached), so **Degraded is the normal,
> honest state** while that persists.

## Compute channels note

Channels live on-chain in the `ComputeChannel` pallet's `Channels` storage
map (key: 32-byte channel id; value: struct with `agent`, `miner`,
`model_hash`, `precision`, `escrow`, `sla`, `opened_at`, `state`, …).
Iterating this map over RPC is slow, so the backend scans it on a separate
background cadence (~45 s, capped at 200 entries / 75 s per scan) on its own
RPC connection, caches the result, and marks it *stale* if a scan fails rather
than blocking the 5-second metrics cycle. "Active" counts every state other
than `Closed` / `Cancelled` / `Expired`.

## Run it

```bash
python3 -m venv .venv
.venv/bin/pip install -r requirements.txt
.venv/bin/uvicorn app.main:app --host 127.0.0.1 --port 8050
```

Then open <http://127.0.0.1:8050>. The JSON snapshot is at
<http://127.0.0.1:8050/api/status>.

## Deploy on Vercel

The repo is Vercel-ready — no build step or configuration needed:

1. In Vercel, **Add New → Project** and import this repository.
2. Leave the framework preset / build settings at their defaults and deploy.
   `vercel.json` rewrites all traffic to the Python serverless function in
   `api/index.py`, which serves the same FastAPI app as the local run.
3. **No environment variables are required.** `FLOP_WALLET` (and the other
   `FLOP_*` variables below) can optionally be set in the project settings.

Serverless caveats:

- **First load can take a few seconds.** A cold instance has no collected
  data yet, so the first `/api/status` request runs one collection pass
  inline while it connects to the chain (bounded at ~25 s; the function
  itself is capped at 60 s). After that, warm instances behave like the
  local version.
- **State is per-instance and in-memory**, exactly like locally — but a
  serverless instance can be recycled at any time, which resets the event
  log and cached snapshot.
- **Compute channels refresh opportunistically.** The channels scan is
  slow, so it stays a background/lazy refresh: on serverless it may show
  as *stale* or still pending until an instance stays warm long enough to
  complete a scan.

## Configuration

| Env var | Default | Purpose |
| --- | --- | --- |
| `FLOP_WALLET` | `5GoRJiFR9cJPUuceYZhX81Dcp14W7F7JXpyFFZ2Q5MzW4qsn` | Wallet watched at startup |
| `FLOP_RPC_URL` | `wss://testnet.flop.network` | Substrate RPC endpoint |
| `FLOP_FAUCET_URL` | `https://faucet.flop.network/health` | Faucet health endpoint |
| `FLOP_GATEWAY_URL` | `https://gateway.testnet.flop.network` | Gateway endpoint |

You can also switch the watched wallet from the dashboard UI, or per request:
`GET /api/status?wallet=<SS58 address>`.

## Layout

```
app/
  main.py            FastAPI app + background collectors (chain, services, channels)
  templates/index.html   Single-page dashboard (Tailwind CDN)
  static/favicon.svg     FLOP logo / favicon
api/
  index.py           Vercel serverless entrypoint (exposes app.main:app)
vercel.json          Vercel routing + function config
requirements.txt
```
