from __future__ import annotations
import asyncpg
from app.config import settings

class Store:
    def __init__(self): self.pool=None
    async def connect(self):
        if settings.database_url:
            dsn=settings.database_url.replace("postgres://","postgresql://",1)
            self.pool=await asyncpg.create_pool(dsn,min_size=1,max_size=5,command_timeout=10,ssl="require")
            async with self.pool.acquire() as c:
                await c.execute("""
                CREATE TABLE IF NOT EXISTS signals(
                  id BIGSERIAL PRIMARY KEY, symbol TEXT NOT NULL, direction TEXT NOT NULL,
                  candle_ts TIMESTAMPTZ NOT NULL, score DOUBLE PRECISION NOT NULL,
                  payload JSONB NOT NULL, created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
                  UNIQUE(symbol,direction,candle_ts));
                CREATE INDEX IF NOT EXISTS ix_signals_created ON signals(created_at DESC);
                CREATE TABLE IF NOT EXISTS feed_events(
                  id BIGSERIAL PRIMARY KEY, event_type TEXT NOT NULL, payload JSONB NOT NULL,
                  created_at TIMESTAMPTZ NOT NULL DEFAULT now());
                """)
    async def save_signal(self,s):
        if not self.pool: return True
        import json
        async with self.pool.acquire() as c:
            row=await c.fetchrow("""INSERT INTO signals(symbol,direction,candle_ts,score,payload)
              VALUES($1,$2,$3,$4,$5::jsonb) ON CONFLICT(symbol,direction,candle_ts) DO NOTHING RETURNING id""",
              s.symbol,s.direction,__import__("datetime").datetime.fromisoformat(s.timestamp),s.score,json.dumps(s.json()))
        return row is not None
    async def close(self):
        if self.pool: await self.pool.close()
