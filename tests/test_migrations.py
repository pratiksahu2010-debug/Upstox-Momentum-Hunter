import asyncio
import os
from pathlib import Path

import asyncpg
import pytest


@pytest.mark.skipif(not os.getenv("DATABASE_URL"), reason="PostgreSQL integration service not configured")
def test_all_neon_migrations_apply_in_order():
    async def run():
        conn = await asyncpg.connect(os.environ["DATABASE_URL"])
        try:
            await conn.execute("""CREATE TABLE IF NOT EXISTS schema_migrations
                (version TEXT PRIMARY KEY, applied_at TIMESTAMPTZ NOT NULL DEFAULT now())""")
            for path in sorted(Path("migrations").glob("[0-9][0-9][0-9]_*.sql")):
                async with conn.transaction():
                    await conn.execute(path.read_text(encoding="utf-8"))
                    await conn.execute("INSERT INTO schema_migrations(version) VALUES($1) ON CONFLICT DO NOTHING", path.name)
            tables = await conn.fetch("""SELECT table_name FROM information_schema.tables
                WHERE table_schema='public'""")
            names = {row["table_name"] for row in tables}
            expected = {"signals", "telegram_outbox", "candles", "virtual_trades",
                        "trades", "trade_events", "symbol_evaluations", "symbol_status",
                        "health_events", "bot_runs", "daily_stats", "schema_migrations"}
            assert expected <= names
            cols = await conn.fetch("""SELECT column_name FROM information_schema.columns
                WHERE table_name='telegram_outbox'""")
            colnames = {row["column_name"] for row in cols}
            assert {"signal_id", "event_id", "status", "failed_at", "last_attempt_at"} <= colnames
        finally:
            await conn.close()
    asyncio.run(run())

def test_store_writes_signal_lifecycle_and_daily_reference_stats():
    from datetime import datetime, date
    from types import SimpleNamespace
    from app.store import Store

    async def run():
        store = Store()
        store.pool = await asyncpg.create_pool(os.environ["DATABASE_URL"], min_size=1, max_size=2)
        stamp = "2027-01-01T09:20:00+05:30"
        symbol = "NEON_CI_TEST"
        payload = {"symbol": symbol, "direction": "LONG", "score": 82.0,
                   "entry": 100.0, "stop": 98.0, "target1": 102.0, "target2": 105.0,
                   "adx": 25.0, "rvol": 1.8, "timestamp": stamp, "setup": "TEST"}
        signal = SimpleNamespace(symbol=symbol, direction="LONG", timestamp=stamp,
            score=82.0, entry=100.0, stop=98.0, adx=25.0, rvol=1.8,
            json=lambda: payload)
        try:
            assert await store.save_signal(signal, "CI test signal")
            row = await store.pool.fetchrow(
                "SELECT id FROM signals WHERE symbol=$1 AND candle_ts=$2", symbol,
                datetime.fromisoformat(stamp))
            assert row is not None
            restored = await store.load_trade_snapshot()
            assert len(restored) == 1 and restored[0]["symbol"] == symbol
            partial = {"symbol": symbol, "direction": "LONG", "entry": 100.0,
                "stop": 100.0, "remaining_fraction": 0.5, "status": "OPEN",
                "opened_at": stamp, "exit_price": 102.0, "best_price": 103.0}
            await store.save_lifecycle_event("TARGET1_PARTIAL_50_BREAKEVEN", partial, "")
            final = {**partial, "stop": 103.0, "exit_price": 105.0, "best_price": 106.0}
            await store.save_lifecycle_event("TARGET2_REACHED", final, "")
            trade = await store.pool.fetchrow(
                "SELECT status,realized_r,exit_price FROM trades WHERE signal_id=$1", row["id"])
            assert trade["status"] == "CLOSED"
            assert trade["realized_r"] == pytest.approx(1.75)
            assert trade["exit_price"] == 105.0
            assert await store.load_trade_snapshot() == []
            await store.save_evaluation(symbol, datetime.fromisoformat(stamp), True, "LONG",
                82.0, None, {"adx": 25.0, "rvol": 1.8, "market_regime": "TRENDING"})
            await store.upsert_symbol_status(symbol, last_signal_direction="LONG",
                last_quality_score=82.0, feed_status="active")
            await store.record_health("ci", "STORE_TEST", "Neon persistence integration passed")
            uncertain_id = await store.pool.fetchval("""INSERT INTO telegram_outbox
                (signal_id,message,status,claimed_at) VALUES($1,'uncertain test','sending',
                now()-interval '3 minutes') RETURNING id""", row["id"])
            assert await store.claim_outbox() is None
            uncertain_status = await store.pool.fetchval(
                "SELECT status FROM telegram_outbox WHERE id=$1", uncertain_id)
            assert uncertain_status == "uncertain"
            event_id = await store.pool.fetchval("""INSERT INTO feed_events(event_type,payload)
                VALUES('CI_DELIVERY_TEST','{}'::jsonb) RETURNING id""")
            await store.pool.execute("""INSERT INTO telegram_outbox(event_id,message)
                VALUES($1,'delivery success test')""", event_id)
            claimed = await store.claim_outbox()
            assert claimed is not None
            await store.finish_outbox(claimed, True)
            sent_status = await store.pool.fetchval(
                "SELECT status FROM telegram_outbox WHERE event_id=$1", event_id)
            assert sent_status == "sent"
            await store.refresh_daily_stats(date(2027, 1, 1))
            stats = (await store.daily_stats(1))[0]
            assert stats["signals_total"] >= 1
            assert stats["calls_wins"] >= 1
            assert stats["avg_realized_r"] is not None
        finally:
            await store.pool.execute("DELETE FROM telegram_outbox WHERE signal_id IN (SELECT id FROM signals WHERE symbol=$1)", symbol)
            await store.pool.execute("DELETE FROM telegram_outbox WHERE event_id IN (SELECT id FROM feed_events WHERE event_type='CI_DELIVERY_TEST')")
            await store.pool.execute("DELETE FROM feed_events WHERE event_type='CI_DELIVERY_TEST'")
            await store.pool.execute("DELETE FROM trade_events WHERE trade_id IN (SELECT id FROM trades WHERE symbol=$1)", symbol)
            await store.pool.execute("DELETE FROM trades WHERE symbol=$1", symbol)
            await store.pool.execute("DELETE FROM signals WHERE symbol=$1", symbol)
            await store.pool.execute("DELETE FROM symbol_evaluations WHERE symbol=$1", symbol)
            await store.pool.execute("DELETE FROM symbol_status WHERE symbol=$1", symbol)
            await store.pool.execute("DELETE FROM health_events WHERE component='ci' AND event_type='STORE_TEST'")
            await store.pool.execute("DELETE FROM daily_stats WHERE report_date=$1", date(2027, 1, 1))
            await store.close()
    asyncio.run(run())
