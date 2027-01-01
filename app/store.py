from __future__ import annotations
import asyncpg,json
from pathlib import Path
from app.config import settings

class Store:
    def __init__(self): self.pool=None
    async def connect(self):
        if not settings.database_url:
            return
        dsn = settings.database_url.replace('postgres://', 'postgresql://', 1)
        self.pool = await asyncpg.create_pool(dsn, min_size=1, max_size=5, command_timeout=10, ssl='require')
        migration_dir = Path(__file__).resolve().parent.parent / 'migrations'
        async with self.pool.acquire() as conn:
            await conn.execute('CREATE TABLE IF NOT EXISTS schema_migrations (version TEXT PRIMARY KEY, applied_at TIMESTAMPTZ NOT NULL DEFAULT now())')
            for path in sorted(migration_dir.glob('[0-9][0-9][0-9]_*.sql')):
                applied = await conn.fetchval('SELECT EXISTS(SELECT 1 FROM schema_migrations WHERE version=$1)', path.name)
                if applied:
                    continue
                async with conn.transaction():
                    await conn.execute(path.read_text(encoding='utf-8'))
                    await conn.execute('INSERT INTO schema_migrations(version) VALUES($1)', path.name)
    async def save_signal(self,s,message):
        if not self.pool: return True
        async with self.pool.acquire() as c:
            async with c.transaction():
                row=await c.fetchrow("""INSERT INTO signals(symbol,direction,candle_ts,score,payload)
                  VALUES($1,$2,$3,$4,$5::jsonb)
                  ON CONFLICT(symbol,direction,candle_ts) DO NOTHING RETURNING id""",
                  s.symbol,s.direction,__import__("datetime").datetime.fromisoformat(s.timestamp),
                  s.score,json.dumps(s.json()))
                if row is None: return False
                if settings.telegram_bot_token and settings.telegram_chat_id:
                    await c.execute("INSERT INTO telegram_outbox(signal_id,message) VALUES($1,$2)",row["id"],message)
        return True
    async def save_candle(self,symbol,timeframe,candle):
        if not self.pool: return
        await self.pool.execute("""INSERT INTO candles(symbol,timeframe,candle_ts,open,high,low,close,
          volume,delta_volume,tick_count) VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10)
          ON CONFLICT(symbol,timeframe,candle_ts) DO NOTHING""",
          symbol,timeframe,candle.start,candle.open,candle.high,candle.low,candle.close,
          candle.volume,candle.delta_volume,candle.ticks)
    async def save_trade_snapshot(self, trades):
        if not self.pool:
            return
        async with self.pool.acquire() as c:
            async with c.transaction():
                await c.execute("DELETE FROM virtual_trades")
                for trade in trades:
                    await c.execute("""INSERT INTO virtual_trades(symbol,direction,payload)
                        VALUES($1,$2,$3::jsonb)""",
                        trade["symbol"], trade["direction"], json.dumps(trade))

    async def load_trade_snapshot(self):
        if not self.pool:
            return []
        rows = await self.pool.fetch("SELECT payload FROM virtual_trades ORDER BY symbol,direction")
        return [json.loads(row["payload"]) if isinstance(row["payload"], str) else row["payload"]
                for row in rows]

    async def save_lifecycle_event(self, event_type, payload, message):
        if not self.pool:
            return False
        async with self.pool.acquire() as c:
            async with c.transaction():
                row = await c.fetchrow(
                    'INSERT INTO feed_events(event_type,payload) VALUES($1,$2::jsonb) RETURNING id',
                    event_type, json.dumps(payload))
                if settings.telegram_bot_token and settings.telegram_chat_id:
                    await c.execute(
                        'INSERT INTO telegram_outbox(event_id,message) VALUES($1,$2)',
                        row['id'], message)
        return True
    async def save_event(self,event_type,payload):
        if not self.pool: return
        await self.pool.execute("INSERT INTO feed_events(event_type,payload) VALUES($1,$2::jsonb)",
                                event_type,json.dumps(payload))
    async def claim_outbox(self):
        if not self.pool: return None
        async with self.pool.acquire() as c:
            async with c.transaction():
                row=await c.fetchrow("""SELECT id,message,attempts FROM telegram_outbox
                  WHERE (status IN ('pending','retry') AND next_attempt_at<=now())
                     OR (status='sending' AND claimed_at<now()-interval '2 minutes')
                  ORDER BY id FOR UPDATE SKIP LOCKED LIMIT 1""")
                if not row: return None
                await c.execute("UPDATE telegram_outbox SET status='sending',claimed_at=now() WHERE id=$1",row["id"])
                return dict(row)
    async def finish_outbox(self,item,success,error=None):
        if not self.pool: return
        attempts=item["attempts"]+1
        if success:
            await self.pool.execute("UPDATE telegram_outbox SET status='sent',attempts=$2,sent_at=now(),last_error=NULL WHERE id=$1",
                                    item["id"],attempts)
        else:
            delay=min(300,2**min(attempts,8))
            await self.pool.execute("""UPDATE telegram_outbox SET status='retry',attempts=$2,
              next_attempt_at=now()+($3 * interval '1 second'),last_error=$4 WHERE id=$1""",
              item["id"],attempts,delay,str(error)[:1000])
    async def close(self):
        if self.pool: await self.pool.close()
