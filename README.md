# Upstox Momentum Hunter

Signal-only NSE F&O underlying momentum scanner, built from scratch for Python 3.11, FastAPI, Upstox Market Data Feed V3, Neon PostgreSQL, Telegram and Render.

## Repository audit

The target repository was empty at the start (GitHub reported repository size 0 and no branches). There was no existing source code, authentication, WebSocket, database, candle, Telegram or deployment configuration to preserve. This is a clean initial implementation rather than a refactor.

## Architecture

- `app/universe.py`: downloads the official Upstox complete BOD instrument master (JSON.GZ); resolves logical symbols and validates cash/index underlying keys against active NSE_FO FUT contracts. Index spot prices are paired with the matched future for volume/depth context.
- `app/backfill.py`: uses official Upstox History V3 through the official Python SDK to warm up completed 1-minute and 5-minute bars before the stream is treated as ready, with paced API requests.
- `MarketDataStreamerV3`: official Upstox Python SDK V3 WebSocket in `full` mode. No Angel One, Dhan or other broker feed.
- `app/candles.py`: internally aggregates tick updates into 1-minute and 5-minute candles in Asia/Kolkata; ignores duplicate/out-of-order tick timestamps and does not synthesize missing bars.
- `app/indicators.py`: EMA 9/21/20/50/200, Bollinger Bands and width percentile, Keltner Channels, MACD, ATR, ADX/DI, RVOL, Donchian and session VWAP.
- `app/engines.py`: separate 45/30/25 point groups for momentum discovery, entry structure and trend confirmation; requires completed-candle breakout, structure and risk gates. A rolling top-30 opportunity ranking is exposed without dropping lower-ranked symbols from evaluation.
- `app/trade_manager.py`: virtual signal lifecycle only; 50% reference booking at +1R, breakeven protection and EMA9/ATR trailing, target and deterioration events. It never sends broker orders.
- `app/backtest.py`: next-bar-open replay with configurable fee/slippage assumptions, MFE/MAE, expectancy/drawdown and LONG/SHORT metrics; includes A-D ablations (momentum only, momentum+entry, momentum+trend, full hybrid).
- `app/store.py`: async Neon/PostgreSQL persistence for completed live candles, signal records, lifecycle events, idempotent signal keys and a transactional Telegram outbox with crash recovery/retries.
- `app/alerts.py`: detailed Telegram signal and management alerts with TradingView link and explicit estimated-CVD disclosure.
- `app/main.py`: FastAPI lifecycle, one stream manager, /ping, /health, /ready and /status.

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

Startup resolves instruments, fetches up to one month of completed 1-minute and 5-minute history for each symbol (Upstox limit for minute intervals), seeds indicators and the virtual trade manager, then opens the live feed. /ready remains false until at least one symbol has 220 warm-up bars and the stream reports connected. Per-symbol backfill failures are exposed in /status. No fake candles are created across feed gaps. After process restart, history is reloaded before readiness.

## Configuration

See `.env.example`. Important initial research defaults: min score 70, RVOL 1.5, RR 1.5, max extension 1.25 ATR, cooldown 30 minutes. They are starting parameters, not proven optima.

## Tests and research

```bash
pip install -r requirements.txt pytest
pytest -q
```

GitHub Actions runs the test suite on pushes and pull requests. The included backtest uses next-bar-open entries, recalculated risk levels and cost assumptions; it reports MFE/MAE, false-breakout proxy, holding duration, target timing and LONG/SHORT splits. The A-D ablation runner compares each engine combination on the same supplied candles. It does not establish profitability. Run it on verified historical data, with identical periods and instruments for all engine ablations, then perform walk-forward and out-of-sample validation. Include brokerage, taxes, slippage, market impact and survivorship/eligibility effects.

## Remaining production gates

This repository is a substantial first implementation, but it is not honestly possible to certify live production readiness from source inspection alone. Before relying on it, verify a live Upstox V3 message against the SDK callback normalizer, validate 1-minute/5-minute candle boundaries during a market session, test reconnect and stale-feed scenarios, confirm Telegram delivery/retry in Neon, and run historical/out-of-sample performance validation. The active virtual signal lifecycle is currently in-memory and resets on process restart; completed lifecycle events are persisted, but open lifecycle state should be reconstructed from the event history or persisted as a current-state table before audit-grade unattended operation. A configurable spread veto (default 30 bps) is applied when bid/ask fields are present in the decoded full-feed payload; validate those fields against a live sample because SDK feed shape may evolve. When no depth quote is present, the spread is unknown and the signal is not rejected by this particular gate.

## Official references

- Upstox Python SDK: https://github.com/upstox/upstox-python
- Market Data Feed V3: https://upstox.com/developer/api-documentation/v3/get-market-data-feed/
- Instrument master: https://upstox.com/developer/api-documentation/instruments/
- Historical Candle V3: https://upstox.com/developer/api-documentation/v3/get-historical-candle-data/
- Authentication: https://upstox.com/developer/api-documentation/authentication/
- Rate limits: https://upstox.com/developer/api-documentation/rate-limiting/
