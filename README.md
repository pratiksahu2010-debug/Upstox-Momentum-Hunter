# Upstox Momentum Hunter

Signal-only NSE F&O underlying momentum scanner, built from scratch for Python 3.11, FastAPI, Upstox Market Data Feed V3, Neon PostgreSQL, Telegram and Render.

## Repository audit

The target repository was empty at the start (GitHub reported repository size 0 and no branches). There was no existing source code, authentication, WebSocket, database, candle, Telegram or deployment configuration to preserve. This is a clean initial implementation rather than a refactor.

## Architecture

- `app/universe.py`: downloads the official Upstox complete BOD instrument master (JSON.GZ); resolves logical symbols and validates cash/index underlying keys against active NSE_FO FUT contracts. Index spot prices are paired with the matched future for volume/depth context.
- `app/backfill.py`: uses official Upstox History V3 through the official Python SDK to warm up completed 1-minute and 5-minute bars before the stream is treated as ready, with paced API requests.
- `MarketDataStreamerV3`: official Upstox Python SDK V3 WebSocket in `full` mode. No Angel One, Dhan or other broker feed.
- `app/candles.py`: internally aggregates tick updates into 1-minute and 5-minute candles in Asia/Kolkata; rejects out-of-order ticks, does not publish partial candles across same-session gaps, records gaps and resets the affected indicator history. The runtime automatically re-backfills a symbol after a detected gap.
- `app/indicators.py`: EMA 9/21/20/50/200, Bollinger Bands and width percentile, Keltner Channels, MACD, ATR, ADX/DI, RVOL, Donchian and session VWAP.
- `app/engines.py`: separate 45/30/25 point groups for momentum discovery, entry structure and trend confirmation; requires completed-candle breakout, structure and risk gates. A rolling top-30 opportunity ranking is exposed without dropping lower-ranked symbols from evaluation.
- `app/trade_manager.py`: virtual signal lifecycle only; 50% reference booking at +1R, breakeven protection and EMA9/ATR trailing, target and deterioration events. Opposite-direction signals supersede the previous lifecycle; active virtual trades are restored from PostgreSQL after restart. It never sends broker orders.
- `app/backtest.py`: next-bar-open replay with configurable fee/slippage assumptions, entry-gap rejection (default 0.5 ATR), a 12-bar/60-minute default maximum holding window, partial booking and live-style EMA9/ATR trailing and momentum exits; includes MFE/MAE, expectancy/drawdown and LONG/SHORT metrics plus A-D ablations.
- `app/store.py`: async Neon/PostgreSQL persistence for completed live candles, signal records, lifecycle events, idempotent signal keys, durable virtual-trade snapshots and a transactional Telegram outbox. SQL files under `migrations/` are the single versioned schema source.
- `app/alerts.py`: detailed Telegram signal and management alerts with TradingView link and explicit estimated-CVD disclosure.
- `app/main.py`: FastAPI lifecycle, one stream manager, /ping, /health, /ready and /status.

## Neon persistence and analytics

Neon PostgreSQL is the durable system of record. The runtime keeps WebSocket ticks in memory and does not write individual ticks to the database. It persists completed candles, accepted signals, per-symbol completed 5-minute evaluations, trade lifecycle events, delivery outcomes and operational events.

The versioned migrations add these data areas. Migration 008 adds reference R-multiple and directional outcome fields to the daily report:

| Table | Stored information |
| --- | --- |
| `signals` | Idempotent accepted LONG/SHORT signals and their original reference setup |
| `trades` | One virtual trade per accepted signal, original stop, current stop, reference exit, reason and timestamps |
| `trade_events` | Append-only partial exits, stop changes, final exits and supersession events |
| `symbol_evaluations` | One upserted result per symbol and completed 5-minute candle, including rejection reason and indicator snapshot |
| `symbol_status` | Latest active/unresolved state, latest price/evaluation, score, rejection and feed status for each watchlist symbol |
| `telegram_outbox` | Queued, sending, retry, sent, failed and uncertain Telegram delivery states |
| `health_events` | WebSocket, backfill, candle-gap, database, evaluation, Telegram and runtime diagnostics |
| `bot_runs` | Process startup/shutdown and instance history |
| `daily_stats` | Recalculated daily signal/evaluation counts, score averages, holding time and exit categories |

`trades` and `trade_events` contain **reference/virtual prices only**. They are not broker-confirmed fills, positions or P&L. LONG and SHORT signal counts are shown as CALL and PUT counts in the daily summary for directional reporting; they do not imply option contracts were traded.

Every completed 5-minute symbol evaluation is stored, including insufficient-history, stale-candle, spread-veto, cooldown, duplicate and no-setup outcomes. Rejected or unresolved symbols are also represented in `symbol_status`. The evaluation history uses a unique `(symbol,candle_ts)` key so a retry updates the same candle rather than duplicating it.

Telegram delivery is transactional with signal/lifecycle persistence. Failed sends retry with bounded exponential backoff and become `failed` after 10 attempts. If a worker lease expires while a message is in `sending`, the row becomes `uncertain` and is not automatically resent: Telegram does not provide an idempotency key, so blindly retrying could duplicate an alert. Reconcile uncertain rows manually before re-queuing.

Daily summaries are refreshed automatically after the configured market close on weekdays. They include CALL/LONG and PUT/SHORT wins/losses, average reference R, holding time, exit categories and accepted-signal quality-score buckets. Reference R is calculated from the virtual entry/stop/exit assumptions, including the 50% target-one partial; it is not broker P&L and does not include actual fills or charges. Inspect the latest counts and daily history at `/analytics`; `/status` includes a compact database summary. Database migration versions are tracked in `schema_migrations` and applied in order at startup.

Active virtual lifecycles are recovered from the normalized `trades` ledger if a restart happens between signal commit and the separate snapshot write; stored stop and partial-profit state are reconciled against that ledger. `virtual_trades` remains the fast snapshot cache, not the sole recovery source.

## Safety

There are no order placement, modification, cancellation or execution calls. This project is permanently signal-only. Entry, stop and target prices are analytical reference levels, not broker orders. No profitability claim is made.

CVD is estimated from cumulative volume changes and tick direction; it is not exchange-reported aggressor-side flow. Liquidity sweep is optional, not a mandatory gate. Completed-candle structure and hard risk/data gates remain mandatory.

## Universe

All 100 logical names from the master prompt remain in the research watchlist; the rolling top-30 rank is informational and never suppresses scanning of the rest. The names are not a guaranteed current F&O list. On startup the application downloads the current Upstox BOD instrument master. A stock is admitted only when both a normal NSE_EQ cash instrument and a non-expired NSE_FO FUT contract exist and the future's `underlying_key` exactly matches the cash `instrument_key`. Index spot prices are subscribed directly and their matching active NSE_FO future is used as the volume/depth participation proxy, because spot indices do not have ordinary traded volume. Missing, renamed, expired or unsupported symbols are reported in /status rather than silently treated as eligible.

The logical list includes `DATAPATN` as in the master prompt. Instrument-master matching is authoritative.

## Install

```bash
python -m venv .venv
# Windows: .venv\\Scripts\\activate
source .venv/bin/activate
pip install -r requirements.txt
cp .env.example .env
uvicorn app.main:app --reload
```

Set `UPSTOX_ACCESS_TOKEN`. Upstox Analytics Token is read-only and supports market data where enabled. Standard OAuth access tokens expire at 3:30 AM the following day and need daily renewal. Never commit tokens, API secrets or Telegram credentials.

## Render

- Blueprint: `render.yaml`
- Build: `pip install -r requirements.txt`
- Start: `uvicorn app.main:app --host 0.0.0.0 --port $PORT`
- Health check: `/ready`
- Keepalive: `/ping`
- Diagnostics: `/health`, `/status`

Use an always-on paid web service for continuous streaming. A free Render service may sleep and cannot provide uninterrupted market data. Add Neon `DATABASE_URL`, Upstox token, Telegram bot token and chat ID as Render environment variables.

## Readiness and recovery

Startup resolves instruments, fetches up to one month of completed 1-minute and 5-minute history for each symbol (Upstox limit for minute intervals), seeds indicators and restores virtual trade state, then opens the live feed. `/ready` remains false until warm-up and stream connection succeed; during the configured market session it additionally requires a recent feed tick. A detected same-session data gap invalidates that symbol's candle history and triggers historical re-backfill before it can generate another signal. Per-symbol backfill failures are exposed in /status. No fake candles are created across feed gaps. After process restart, history is reloaded before readiness.

## Configuration

See `.env.example`. Important initial research defaults: min score 70, RVOL 1.5, RR 1.5, max extension 1.25 ATR, cooldown 30 minutes. They are starting parameters, not proven optima.

## Tests and research

```bash
pip install -r requirements.txt pytest
pytest -q
```

GitHub Actions runs the test suite on pushes and pull requests, including a PostgreSQL 16 integration service that applies the complete migration chain and exercises signal, trade lifecycle, recovery and daily-stat persistence. The included backtest uses next-bar-open entries, recalculated risk levels and cost assumptions; it reports MFE/MAE, false-breakout proxy, holding duration, target timing and LONG/SHORT splits. The A-D ablation runner compares each engine combination on the same supplied candles. It does not establish profitability. Run it on verified historical data, with identical periods and instruments for all engine ablations, then perform walk-forward and out-of-sample validation. Include brokerage, taxes, slippage, market impact and survivorship/eligibility effects.

## Remaining production gates

This repository is a substantial first implementation, but it is not honestly possible to certify live production readiness from source inspection alone. Before relying on it, verify a live Upstox V3 message against the SDK callback normalizer, validate 1-minute/5-minute candle boundaries during a market session, test reconnect and stale-feed scenarios, confirm Telegram delivery/retry and virtual-trade recovery in Neon, and run historical/out-of-sample performance validation. The backtest is a more conservative approximation of the live lifecycle, not an exact replay: live lifecycle management evaluates 1-minute candles while the current backtest executes on 5-minute candles. OHLC-only bars cannot reveal intrabar event ordering; it deliberately assumes stop-first when stop and target are both touched. For final parity testing, feed synchronized 1-minute management bars to a future dedicated replay mode. Virtual signal lifecycle snapshots are persisted in `virtual_trades` and restored on restart. The schema is applied through numbered SQL migrations tracked in `schema_migrations`; the migration files are authoritative. A configurable spread veto (default 30 bps) is applied when bid/ask fields are present in the decoded full-feed payload; validate those fields against a live sample because SDK feed shape may evolve. When no depth quote is present, the spread is unknown and the signal is not rejected by this particular gate.

## Official references

- Upstox Python SDK: https://github.com/upstox/upstox-python
- Market Data Feed V3: https://upstox.com/developer/api-documentation/v3/get-market-data-feed/
- Instrument master: https://upstox.com/developer/api-documentation/instruments/
- Historical Candle V3: https://upstox.com/developer/api-documentation/v3/get-historical-candle-data/
- Authentication: https://upstox.com/developer/api-documentation/authentication/
- Rate limits: https://upstox.com/developer/api-documentation/rate-limiting/
