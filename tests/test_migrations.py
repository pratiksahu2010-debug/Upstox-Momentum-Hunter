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
