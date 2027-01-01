from __future__ import annotations
import asyncpg,json
from datetime import datetime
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
    async def save_signal(self,s,message,entry_metrics=None):
        if not self.pool: return True
        async with self.pool.acquire() as c:
            async with c.transaction():
                payload=s.json()
                payload["stop_distance"]=abs(float(s.entry)-float(s.stop))
                payload["market_regime"]="TRENDING" if s.adx>=20 else "RANGE_OR_WEAK_TREND"
                payload["entry_candle_metrics"]=entry_metrics or {}
                row=await c.fetchrow("""INSERT INTO signals(symbol,direction,candle_ts,score,payload)
                  VALUES($1,$2,$3,$4,$5::jsonb)
                  ON CONFLICT(symbol,direction,candle_ts) DO NOTHING RETURNING id""",
                  s.symbol,s.direction,__import__("datetime").datetime.fromisoformat(s.timestamp),
                  s.score,json.dumps(payload))
                if row is None: return False
                await c.execute("""INSERT INTO trades
                  (signal_id,symbol,direction,entry_price,original_stop,current_stop,opened_at,
                   quality_score,adx,relative_volume,market_regime,entry_metrics)
                  VALUES($1,$2,$3,$4,$5,$5,$6,$7,$8,$9,$10,$11::jsonb)
                  ON CONFLICT(signal_id) DO NOTHING""",
                  row["id"],s.symbol,s.direction,s.entry,s.stop,
                  __import__("datetime").datetime.fromisoformat(s.timestamp),s.score,s.adx,s.rvol,
                  ("TRENDING" if s.adx>=20 else "RANGE_OR_WEAK_TREND"),json.dumps(payload))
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
        snapshot_rows=await self.pool.fetch("SELECT payload FROM virtual_trades")
        snapshots={}
        for row in snapshot_rows:
            value=row["payload"]
            value=json.loads(value) if isinstance(value,str) else value
            snapshots[(value["symbol"],value["direction"])]=value
        # The normalized trades ledger is the recovery source of truth. This also
        # recovers a signal committed just before a process crash interrupted the
        # separate in-memory TradeManager snapshot write.
        rows=await self.pool.fetch("""SELECT symbol,direction,entry_price,original_stop,
            current_stop,opened_at,status,entry_metrics FROM trades
            WHERE status IN ('OPEN','PARTIAL') ORDER BY opened_at""")
        latest={}
        for row in rows:
            metrics=row["entry_metrics"]
            metrics=json.loads(metrics) if isinstance(metrics,str) else metrics
            key=(row["symbol"],row["direction"])
            opened_at=row["opened_at"]
            snapshot=snapshots.get(key)
            if snapshot:
                try:
                    snap_opened=datetime.fromisoformat(snapshot["opened_at"])
                    if snap_opened==opened_at:
                        restored=dict(snapshot)
                        restored["stop"]=float(row["current_stop"])
                        if row["status"]=="PARTIAL":
                            restored["target1_booked"]=True
                            restored["remaining_fraction"]=0.5
                        latest[row["symbol"]]=restored
                        continue
                except (KeyError,TypeError,ValueError): pass
            entry=float(row["entry_price"])
            risk=abs(entry-float(row["original_stop"]))
            target1=float(metrics.get("target1",entry+risk if row["direction"]=="LONG" else entry-risk))
            target2=float(metrics.get("target2",entry+2.5*risk if row["direction"]=="LONG" else entry-2.5*risk))
            latest[row["symbol"]]={"symbol":row["symbol"],"direction":row["direction"],
                "entry":entry,"stop":float(row["current_stop"]),"target1":target1,"target2":target2,
                "risk":risk,"remaining_fraction":0.5 if row["status"]=="PARTIAL" else 1.0,
                "target1_booked":row["status"]=="PARTIAL","best_price":entry,
                "status":"OPEN","opened_at":opened_at.isoformat(),"exit_price":None}
        return list(latest.values())

    async def save_lifecycle_event(self, event_type, payload, message):
        if not self.pool:
            return False
        async with self.pool.acquire() as c:
            async with c.transaction():
                row = await c.fetchrow(
                    'INSERT INTO feed_events(event_type,payload) VALUES($1,$2::jsonb) RETURNING id',
                    event_type, json.dumps(payload))
                opened_at=payload.get("opened_at")
                if isinstance(opened_at,str):
                    opened_at=__import__("datetime").datetime.fromisoformat(opened_at)
                trade = await c.fetchrow("""SELECT id FROM trades
                    WHERE symbol=$1 AND direction=$2 AND opened_at=$3
                    AND status IN ('OPEN','PARTIAL') FOR UPDATE""",
                    payload.get("symbol"),payload.get("direction"),opened_at)
                if trade:
                    trade_id=trade["id"]
                    exit_price=payload.get("exit_price")
                    closed=event_type in ("STOP_INVALIDATED","TARGET2_REACHED",
                        "MOMENTUM_DETERIORATION_EXIT","OPPOSITE_SIGNAL_SUPERSEDED",
                        "SAME_DIRECTION_REPLACED")
                    new_status=("CLOSED" if closed else
                        "PARTIAL" if event_type=="TARGET1_PARTIAL_50_BREAKEVEN" else None)
                    await c.execute("""UPDATE trades SET current_stop=COALESCE($2,current_stop),
                        exit_price=COALESCE($3,exit_price),exit_reason=CASE WHEN $4 THEN $5 ELSE exit_reason END,
                        status=COALESCE($6,status),closed_at=CASE WHEN $4 THEN now() ELSE closed_at END,
                        realized_r=realized_r + CASE
                          WHEN $5='TARGET1_PARTIAL_50_BREAKEVEN' THEN
                            (1-COALESCE($7::double precision,0.5::double precision)) *
                            ((CASE WHEN direction='LONG' THEN $3-entry_price ELSE entry_price-$3 END) /
                             NULLIF(abs(entry_price-original_stop),0))
                          WHEN $4 THEN COALESCE($7::double precision,1.0::double precision) *
                            ((CASE WHEN direction='LONG' THEN COALESCE($3,current_stop)-entry_price
                                   ELSE entry_price-COALESCE($3,current_stop) END) /
                             NULLIF(abs(entry_price-original_stop),0))
                          ELSE 0 END,
                        updated_at=now() WHERE id=$1""",trade_id,payload.get("stop"),exit_price,
                        closed,event_type,new_status,payload.get("remaining_fraction"))
                    reference_price=(payload.get("best_price") if event_type=="TRAILING_STOP_UPDATED"
                        else payload.get("exit_price") or payload.get("best_price") or payload.get("entry"))
                    await c.execute("""INSERT INTO trade_events
                        (trade_id,event_type,reference_price,stop_price,remaining_fraction,payload)
                        VALUES($1,$2,$3,$4,$5,$6::jsonb)""",trade_id,event_type,
                        reference_price,payload.get("stop"),payload.get("remaining_fraction"),json.dumps(payload))
                if message and settings.telegram_bot_token and settings.telegram_chat_id:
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
                # Telegram has no idempotency key. A process crash after the API accepted
                # a message but before the DB commit is therefore an uncertain outcome.
                # Do not blindly resend it and create a duplicate alert.
                uncertain=await c.fetch("""UPDATE telegram_outbox SET status='uncertain',
                  last_error='Worker lease expired while sending; delivery outcome unknown'
                  WHERE status='sending' AND claimed_at<now()-interval '2 minutes'
                  RETURNING id""")
                for pending in uncertain:
                    await c.execute("""INSERT INTO health_events
                      (severity,component,event_type,message,payload)
                      VALUES('WARNING','telegram','DELIVERY_OUTCOME_UNCERTAIN',
                        'Telegram worker lease expired; automatic resend suppressed',
                        jsonb_build_object('outbox_id',$1::bigint))""",pending["id"])
                row=await c.fetchrow("""SELECT id,message,attempts FROM telegram_outbox
                  WHERE status IN ('pending','retry') AND next_attempt_at<=now()
                  ORDER BY id FOR UPDATE SKIP LOCKED LIMIT 1""")
                if not row: return None
                await c.execute("UPDATE telegram_outbox SET status='sending',claimed_at=now(),last_attempt_at=now() WHERE id=$1",row["id"])
                return dict(row)
    async def finish_outbox(self,item,success,error=None):
        if not self.pool: return
        attempts=item["attempts"]+1
        if success:
            await self.pool.execute("""UPDATE telegram_outbox SET status='sent',attempts=$2,
              sent_at=now(),last_attempt_at=now(),last_error=NULL WHERE id=$1""",item["id"],attempts)
            try: await self.record_health("telegram","DELIVERED",f"Outbox item {item['id']} delivered")
            except Exception: pass
        elif attempts >= 10:
            await self.pool.execute("""UPDATE telegram_outbox SET status='failed',attempts=$2,
              failed_at=now(),last_attempt_at=now(),last_error=$3 WHERE id=$1""",
              item["id"],attempts,str(error)[:1000])
            try:
                await self.record_health("telegram","DELIVERY_FAILED",str(error),"ERROR",
                                         payload={"outbox_id":item["id"],"attempts":attempts})
            except Exception: pass
        else:
            delay=min(300,2**min(attempts,8))
            await self.pool.execute("""UPDATE telegram_outbox SET status='retry',attempts=$2,
              last_attempt_at=now(),next_attempt_at=now()+($3 * interval '1 second'),
              last_error=$4 WHERE id=$1""",item["id"],attempts,delay,str(error)[:1000])

    async def save_evaluation(self, symbol, candle_ts, accepted=False, direction=None,
                              quality_score=None, rejection_reason=None, metrics=None):
        if not self.pool: return
        m=metrics or {}
        await self.pool.execute("""INSERT INTO symbol_evaluations
          (symbol,candle_ts,accepted,direction,quality_score,rejection_reason,adx,relative_volume,
           atr,close_price,vwap,ema9,ema21,macd_hist,market_regime,metrics)
          VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16::jsonb)
          ON CONFLICT(symbol,candle_ts) DO UPDATE SET accepted=EXCLUDED.accepted,
           direction=EXCLUDED.direction,quality_score=EXCLUDED.quality_score,
           rejection_reason=EXCLUDED.rejection_reason,adx=EXCLUDED.adx,
           relative_volume=EXCLUDED.relative_volume,atr=EXCLUDED.atr,
           close_price=EXCLUDED.close_price,vwap=EXCLUDED.vwap,ema9=EXCLUDED.ema9,
           ema21=EXCLUDED.ema21,macd_hist=EXCLUDED.macd_hist,market_regime=EXCLUDED.market_regime,
           metrics=EXCLUDED.metrics""",symbol,candle_ts,bool(accepted),direction,quality_score,
           rejection_reason,m.get("adx"),m.get("rvol"),m.get("atr"),m.get("close"),
           m.get("vwap"),m.get("ema9"),m.get("ema21"),m.get("macd_hist"),
           m.get("market_regime"),json.dumps(m,default=str))

    async def upsert_symbol_status(self, symbol, **values):
        if not self.pool: return
        payload=values.get("status_payload") or {}
        await self.pool.execute("""INSERT INTO symbol_status
          (symbol,instrument_key,active,last_evaluated_at,last_candle_at,last_price,
           last_signal_direction,last_quality_score,last_rejection_reason,feed_status,status_payload,updated_at)
          VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11::jsonb,now())
          ON CONFLICT(symbol) DO UPDATE SET instrument_key=COALESCE(EXCLUDED.instrument_key,symbol_status.instrument_key),
           active=EXCLUDED.active,
           last_evaluated_at=COALESCE(EXCLUDED.last_evaluated_at,symbol_status.last_evaluated_at),
           last_candle_at=COALESCE(EXCLUDED.last_candle_at,symbol_status.last_candle_at),
           last_price=COALESCE(EXCLUDED.last_price,symbol_status.last_price),
           last_signal_direction=COALESCE(EXCLUDED.last_signal_direction,symbol_status.last_signal_direction),
           last_quality_score=COALESCE(EXCLUDED.last_quality_score,symbol_status.last_quality_score),
           last_rejection_reason=CASE WHEN EXCLUDED.last_evaluated_at IS NULL
             THEN symbol_status.last_rejection_reason ELSE EXCLUDED.last_rejection_reason END,
           feed_status=EXCLUDED.feed_status,
           status_payload=EXCLUDED.status_payload,updated_at=now()""",
          symbol,values.get("instrument_key"),values.get("active",True),
          values.get("last_evaluated_at"),values.get("last_candle_at"),values.get("last_price"),
          values.get("last_signal_direction"),values.get("last_quality_score"),
          values.get("last_rejection_reason"),values.get("feed_status","active"),json.dumps(payload,default=str))

    async def record_health(self, component, event_type, message, severity="INFO", symbol=None, payload=None):
        if not self.pool: return
        await self.pool.execute("""INSERT INTO health_events
          (severity,component,event_type,message,symbol,payload)
          VALUES($1,$2,$3,$4,$5,$6::jsonb)""",severity,component,event_type,
          str(message)[:2000],symbol,json.dumps(payload or {},default=str))

    async def start_run(self, instance_id, payload=None):
        if not self.pool: return None
        async with self.pool.acquire() as c:
            async with c.transaction():
                await c.execute("""UPDATE bot_runs SET status='CRASHED',stopped_at=now(),
                    stop_reason='process restarted without graceful shutdown'
                    WHERE status='RUNNING' AND stopped_at IS NULL""")
                return await c.fetchval("""INSERT INTO bot_runs(instance_id,startup_payload)
                    VALUES($1,$2::jsonb) RETURNING id""",instance_id,json.dumps(payload or {},default=str))

    async def stop_run(self, run_id, reason, payload=None):
        if not self.pool or run_id is None: return
        await self.pool.execute("""UPDATE bot_runs SET stopped_at=now(),status='STOPPED',
          stop_reason=$2,shutdown_payload=$3::jsonb WHERE id=$1 AND stopped_at IS NULL""",
          run_id,reason,json.dumps(payload or {},default=str))

    async def refresh_daily_stats(self, report_date):
        if not self.pool: return
        await self.pool.execute("""INSERT INTO daily_stats
          (report_date,signals_total,calls_total,puts_total,evaluations_total,rejected_total,
           accepted_total,avg_quality_score,avg_holding_minutes,closed_trades,stop_exits,
           target_exits,momentum_exits,calls_wins,calls_losses,puts_wins,puts_losses,
           avg_realized_r,report_payload,calculated_at)
          SELECT $1,
           (SELECT count(*) FROM signals WHERE (created_at AT TIME ZONE 'Asia/Kolkata')::date=$1),
           (SELECT count(*) FROM signals WHERE direction='LONG' AND (created_at AT TIME ZONE 'Asia/Kolkata')::date=$1),
           (SELECT count(*) FROM signals WHERE direction='SHORT' AND (created_at AT TIME ZONE 'Asia/Kolkata')::date=$1),
           (SELECT count(*) FROM symbol_evaluations WHERE (candle_ts AT TIME ZONE 'Asia/Kolkata')::date=$1),
           (SELECT count(*) FROM symbol_evaluations WHERE NOT accepted AND (candle_ts AT TIME ZONE 'Asia/Kolkata')::date=$1),
           (SELECT count(*) FROM symbol_evaluations WHERE accepted AND (candle_ts AT TIME ZONE 'Asia/Kolkata')::date=$1),
           (SELECT avg(quality_score) FROM symbol_evaluations WHERE accepted AND (candle_ts AT TIME ZONE 'Asia/Kolkata')::date=$1),
           (SELECT avg(extract(epoch FROM (closed_at-opened_at))/60.0) FROM trades WHERE closed_at IS NOT NULL AND (closed_at AT TIME ZONE 'Asia/Kolkata')::date=$1),
           (SELECT count(*) FROM trades WHERE closed_at IS NOT NULL AND (closed_at AT TIME ZONE 'Asia/Kolkata')::date=$1),
           (SELECT count(*) FROM trades WHERE exit_reason='STOP_INVALIDATED' AND (closed_at AT TIME ZONE 'Asia/Kolkata')::date=$1),
           (SELECT count(*) FROM trades WHERE exit_reason='TARGET2_REACHED' AND (closed_at AT TIME ZONE 'Asia/Kolkata')::date=$1),
           (SELECT count(*) FROM trades WHERE exit_reason='MOMENTUM_DETERIORATION_EXIT' AND (closed_at AT TIME ZONE 'Asia/Kolkata')::date=$1),
           (SELECT count(*) FROM trades WHERE status='CLOSED' AND direction='LONG' AND realized_r>0 AND (closed_at AT TIME ZONE 'Asia/Kolkata')::date=$1),
           (SELECT count(*) FROM trades WHERE status='CLOSED' AND direction='LONG' AND realized_r<=0 AND (closed_at AT TIME ZONE 'Asia/Kolkata')::date=$1),
           (SELECT count(*) FROM trades WHERE status='CLOSED' AND direction='SHORT' AND realized_r>0 AND (closed_at AT TIME ZONE 'Asia/Kolkata')::date=$1),
           (SELECT count(*) FROM trades WHERE status='CLOSED' AND direction='SHORT' AND realized_r<=0 AND (closed_at AT TIME ZONE 'Asia/Kolkata')::date=$1),
           (SELECT avg(realized_r) FROM trades WHERE status='CLOSED' AND (closed_at AT TIME ZONE 'Asia/Kolkata')::date=$1),
           jsonb_build_object(
             'source','signals+symbol_evaluations+trades',
             'broker_fills',false,
             'quality_score_buckets',(SELECT COALESCE(jsonb_object_agg(bucket,n), '{}'::jsonb)
               FROM (SELECT CASE WHEN quality_score<75 THEN '70-74'
                                 WHEN quality_score<80 THEN '75-79'
                                 WHEN quality_score<85 THEN '80-84'
                                 WHEN quality_score<90 THEN '85-89' ELSE '90+' END AS bucket,
                            count(*) AS n
                     FROM symbol_evaluations WHERE accepted AND quality_score IS NOT NULL
                       AND (candle_ts AT TIME ZONE 'Asia/Kolkata')::date=$1 GROUP BY 1) q)),
           now()
          ON CONFLICT(report_date) DO UPDATE SET signals_total=EXCLUDED.signals_total,
           calls_total=EXCLUDED.calls_total,puts_total=EXCLUDED.puts_total,
           evaluations_total=EXCLUDED.evaluations_total,rejected_total=EXCLUDED.rejected_total,
           accepted_total=EXCLUDED.accepted_total,avg_quality_score=EXCLUDED.avg_quality_score,
           avg_holding_minutes=EXCLUDED.avg_holding_minutes,closed_trades=EXCLUDED.closed_trades,
           stop_exits=EXCLUDED.stop_exits,target_exits=EXCLUDED.target_exits,
           momentum_exits=EXCLUDED.momentum_exits,calls_wins=EXCLUDED.calls_wins,
           calls_losses=EXCLUDED.calls_losses,puts_wins=EXCLUDED.puts_wins,
           puts_losses=EXCLUDED.puts_losses,avg_realized_r=EXCLUDED.avg_realized_r,
           report_payload=EXCLUDED.report_payload,calculated_at=now()""",report_date)

    async def daily_stats(self, limit=30):
        if not self.pool: return []
        rows=await self.pool.fetch("""SELECT report_date,signals_total,calls_total,puts_total,
          evaluations_total,rejected_total,accepted_total,avg_quality_score,avg_holding_minutes,
          closed_trades,stop_exits,target_exits,momentum_exits,calls_wins,calls_losses,
          puts_wins,puts_losses,avg_realized_r,report_payload,calculated_at
          FROM daily_stats ORDER BY report_date DESC LIMIT $1""",limit)
        return [dict(row) for row in rows]

    async def analytics_summary(self):
        if not self.pool: return {"database_connected":False}
        rows=await self.pool.fetchrow("""SELECT
          (SELECT count(*) FROM signals) AS signals,
          (SELECT count(*) FROM symbol_evaluations) AS evaluations,
          (SELECT count(*) FROM symbol_evaluations WHERE NOT accepted) AS rejected,
          (SELECT count(*) FROM trades WHERE status IN ('OPEN','PARTIAL')) AS active_trades,
          (SELECT count(*) FROM trades WHERE status='CLOSED') AS closed_trades,
          (SELECT count(*) FROM health_events) AS health_events,
          (SELECT count(*) FROM telegram_outbox WHERE status IN ('pending','retry','sending')) AS pending_notifications,
          (SELECT count(*) FROM telegram_outbox WHERE status='uncertain') AS uncertain_notifications,
          (SELECT count(*) FROM telegram_outbox WHERE status='failed') AS failed_notifications""")
        return dict(rows) if rows else {}

    async def close(self):
        if self.pool: await self.pool.close()
