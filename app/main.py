from __future__ import annotations
import asyncio,json,logging,time,os,socket
import pandas as pd,copy
from contextlib import asynccontextmanager
from datetime import datetime,timedelta
from zoneinfo import ZoneInfo
from fastapi import FastAPI
from app.config import settings
from app.universe import load_universe
from app.candles import CandleBuilder
from app.engines import evaluate,rank_opportunity,diagnose_rejection
from app.alerts import send_telegram,format_signal
from app.store import Store
from app.backfill import backfill_symbol
from app.trade_manager import TradeManager
from app.indicators import enrich

logging.basicConfig(level=settings.log_level.upper(),format="%(asctime)s %(levelname)s %(name)s %(message)s")
log=logging.getLogger("momentum-hunter"); IST=ZoneInfo("Asia/Kolkata")
state={"ready":False,"stream_connected":False,"last_tick":None,"last_price_tick":None,"last_error":None,
 "universe_active":0,"universe_rejected":{},"signals":0,"ticks":0,"backfill_complete":False,
 "backfill_ready":0,"backfill_failed":[],"alerts_sent":0,"database_connected":False,"database_error":None,
 "active_opportunities":[],"readiness_reason":"starting","feed_stale":False}
builder=CandleBuilder(); store=Store(); trade_manager=TradeManager()
streamer=None; loop=None; run_id=None; key_to_symbol={}; key_to_volume_symbol={}; symbol_kind={}
symbol_cumulative_volume={}; symbol_last_tick={}; symbol_spread_bps={}; last_alert={}
symbol_volume_key={}; refreshing_symbols=set()
refresh_semaphore=asyncio.Semaphore(4); refresh_rate_lock=asyncio.Lock(); refresh_next_request=[0.0]

def _walk(obj):
    if isinstance(obj,dict):
        yield obj
        for value in obj.values(): yield from _walk(value)
    elif isinstance(obj,list):
        for value in obj: yield from _walk(value)

def _extract_tick(message):
    """Normalize Upstox SDK V3 feed dictionaries. CVD uses estimated tick-rule data only."""
    if isinstance(message,str):
        try: message=json.loads(message)
        except ValueError: return []
    if not isinstance(message,dict): return []
    out=[]; feeds=message.get("feeds",{})
    if isinstance(feeds,dict):
        for instrument_key,payload in feeds.items():
            ltpc=None; volume=None; bid=None; ask=None
            for node in _walk(payload):
                if not isinstance(node,dict): continue
                if isinstance(node.get("ltpc"),dict): ltpc=node["ltpc"]
                if volume is None and node.get("vtt") is not None: volume=node["vtt"]
                if bid is None and ask is None and node.get("bidP") is not None and node.get("askP") is not None:
                    bid=node["bidP"]; ask=node["askP"]
            if ltpc and ltpc.get("ltp") is not None:
                spread=((float(ask)-float(bid))/((float(ask)+float(bid))/2)*10000
                        if bid and ask and float(ask)>=float(bid)>0 else None)
                out.append((instrument_key,float(ltpc["ltp"]),
                  float(volume) if volume is not None else None,ltpc.get("ltt"),spread))
    if not out:
        for node in _walk(message):
            key=node.get("instrument_key") or node.get("instrumentKey"); ltpc=node.get("ltpc")
            if key and isinstance(ltpc,dict) and ltpc.get("ltp") is not None:
                out.append((key,float(ltpc["ltp"]),float(node.get("vtt",0)) or None,
                            ltpc.get("ltt"),None))
    return list({x[0]:x for x in out}.values())

def _tick_datetime(value,received):
    try:
        if value is not None:
            n=int(value)
            return datetime.fromtimestamp(n/1000 if n>10**11 else n,IST)
    except (ValueError,TypeError,OverflowError): pass
    return received

def _on_message(message):
    if loop and not loop.is_closed(): loop.call_soon_threadsafe(_handle_message,message)

async def _persist_candle(symbol,minutes,candle):
    try: await store.save_candle(symbol,minutes,candle)
    except Exception as exc:
        state["database_connected"]=False; state["database_error"]=str(exc)
        log.exception("Candle persistence failed for %s/%sm",symbol,minutes)

def _handle_message(message):
    received=datetime.now(IST)
    for key,price,volume,tick_ts,spread in _extract_tick(message):
        if key in key_to_volume_symbol:
            volume_symbol=key_to_volume_symbol[key]
            if volume is not None: symbol_cumulative_volume[volume_symbol]=volume
            if spread is not None: symbol_spread_bps[volume_symbol]=spread
            state["last_tick"]=received.isoformat(); state["ticks"]+=1
            continue
        symbol=key_to_symbol.get(key)
        if not symbol: continue
        ts=_tick_datetime(tick_ts,received)
        if symbol_kind.get(symbol)=="INDEX":
            volume=symbol_cumulative_volume.get(symbol)
        previous=symbol_last_tick.get(symbol)
        signature=(ts,price,volume)
        if previous and (ts<previous[0] or signature==previous): continue
        symbol_last_tick[symbol]=signature
        if spread is not None: symbol_spread_bps[symbol]=spread
        state["last_tick"]=received.isoformat(); state["last_price_tick"]=received.isoformat(); state["ticks"]+=1
        gaps_before=builder.gaps[symbol]
        closed_bars=builder.on_tick(symbol,price,volume,ts)
        if builder.gaps[symbol] > gaps_before:
            asyncio.create_task(store.record_health("candles","INTRADAY_GAP_DETECTED",
                "Same-session candle gap detected; history refresh scheduled","WARNING",symbol,
                {"gap_count":builder.gaps[symbol]}))
            asyncio.create_task(_refresh_symbol_history(symbol))
        for minutes,candle in closed_bars:
            asyncio.create_task(_persist_candle(symbol,minutes,candle))
            if minutes==1:
                for trade,event in trade_manager.on_bar(symbol,candle,builder.frame(symbol,1)):
                    asyncio.create_task(_send_lifecycle(copy.deepcopy(trade),event))
                asyncio.create_task(_persist_trade_state())
            elif minutes==5:
                asyncio.create_task(_evaluate_symbol(symbol,candle.start))

async def _limited_refresh_backfill(key,interval):
    async with refresh_semaphore:
        async with refresh_rate_lock:
            now=asyncio.get_running_loop().time()
            delay=max(0.0,refresh_next_request[0]-now)
            if delay: await asyncio.sleep(delay)
            refresh_next_request[0]=asyncio.get_running_loop().time()+0.13
        return await backfill_symbol(key,settings.upstox_access_token,interval)

async def _refresh_symbol_history(symbol):
    if symbol in refreshing_symbols or not settings.upstox_access_token:
        return
    refreshing_symbols.add(symbol)
    try:
        price_key=next((key for key,value in key_to_symbol.items() if value==symbol),None)
        if not price_key:
            return
        rows5,rows1=await asyncio.gather(
            _limited_refresh_backfill(price_key,'5'),
            _limited_refresh_backfill(price_key,'1'))
        volume_key=symbol_volume_key.get(symbol)
        if volume_key and symbol_kind.get(symbol)=='INDEX':
            v5,v1=await asyncio.gather(
                _limited_refresh_backfill(volume_key,'5'),
                _limited_refresh_backfill(volume_key,'1'))
            def merge_volume(prices,volumes):
                lookup={str(row[0]):float(row[5] or 0) for row in volumes}
                return [[*row[:5],lookup.get(str(row[0]),float(row[5] or 0)),*row[6:]] for row in prices]
            rows5,rows1=merge_volume(rows5,v5),merge_volume(rows1,v1)
        builder.seed(symbol,5,rows5)
        builder.seed(symbol,1,rows1)
        log.info('Historical candles refreshed after feed gap: %s',symbol)
    except Exception as exc:
        try: await store.record_health("backfill","GAP_RECOVERY_FAILED",str(exc),"ERROR",symbol)
        except Exception: pass
        log.exception('Could not refresh historical candles after gap for %s',symbol)
    finally:
        refreshing_symbols.discard(symbol)

async def _persist_trade_state():
    try:
        await store.save_trade_snapshot(trade_manager.snapshot())
    except Exception as exc:
        state["database_connected"]=False; state["database_error"]=str(exc)
        log.exception("Virtual trade snapshot persistence failed")

async def _send_lifecycle(trade,event):
    payload={"symbol":trade.symbol,"direction":trade.direction,"entry":trade.entry,
             "stop":trade.stop,"remaining_fraction":trade.remaining_fraction,
             "status":trade.status,"opened_at":trade.opened_at,
             "exit_price":getattr(trade,"exit_price",None),"best_price":trade.best_price}
    text=(f"📊 SIGNAL MANAGEMENT — {event}\nSymbol: {trade.symbol}\nDirection: {trade.direction}\n"
          f"Reference entry: {trade.entry:.2f}\nUpdated stop: {trade.stop:.2f}\n"
          f"Remaining reference fraction: {trade.remaining_fraction:.0%}\nSignal-only: no broker action taken.")
    await _persist_trade_state()
    notify=event!="TRAILING_STOP_UPDATED"
    try:
        queued=await store.save_lifecycle_event(event,payload,text if notify else "")
        if not queued and notify:
            sent=await send_telegram(text)
            if sent: state["alerts_sent"]+=1
    except Exception as exc:
        state["database_connected"]=False; state["database_error"]=str(exc)
        log.exception("Lifecycle outbox persistence failed; attempting direct alert")
        if notify:
            try:
                sent=await send_telegram(text)
                if sent: state["alerts_sent"]+=1
            except Exception: log.exception("trade lifecycle alert failed")

async def _evaluate_symbol(symbol,candle_ts):
    now=datetime.now(IST)
    frame=builder.frame(symbol,5)
    rejection=None; signal=None; metrics={}
    try:
        if frame.empty:
            rejection="NO_COMPLETED_CANDLE_HISTORY"
        else:
            try:
                if len(frame)>=2:
                    d=enrich(frame); x=d.iloc[-1]
                    for key in ("open","high","low","close","volume","atr","rvol","adx","vwap","ema9","ema21","macd_hist","macd_accel","di_plus","di_minus","range_atr","close_location","bb_width","bb_width_pct"):
                        value=x.get(key)
                        if value is not None and not pd.isna(value): metrics[key]=float(value)
                    metrics["market_regime"]="TRENDING" if metrics.get("adx",0)>=20 else "RANGE_OR_WEAK_TREND"
                    metrics["candle_ticks"]=int(frame.iloc[-1].get("ticks",0))
            except Exception as metric_exc: metrics={"metric_error":str(metric_exc)[:300]}
            if now.time()<datetime.strptime(settings.market_open,"%H:%M").time() or now.time()>datetime.strptime(settings.market_close,"%H:%M").time():
                rejection="OUTSIDE_CONFIGURED_MARKET_SESSION"
            elif (now-(candle_ts+timedelta(minutes=5))).total_seconds()>settings.stale_feed_seconds*3:
                rejection="STALE_COMPLETED_CANDLE"
            elif symbol_spread_bps.get(symbol) is not None and symbol_spread_bps[symbol]>settings.max_spread_bps:
                rejection="SPREAD_ABOVE_LIMIT"
            elif len(frame)<220: rejection="INSUFFICIENT_INDICATOR_WARMUP"
            else:
                ranking={}
                for item in state["active_opportunities"]:
                    try:
                        age=(now-datetime.fromisoformat(item["timestamp"])).total_seconds()
                        if age<=900: ranking[item["symbol"]]=item
                    except (TypeError,ValueError): continue
                ranked=rank_opportunity(symbol,frame)
                if ranked:
                    ranking[symbol]=ranked
                    metrics["rank_score"]=ranked["rank_score"]
                state["active_opportunities"]=sorted(ranking.values(),key=lambda item:item["rank_score"],reverse=True)[:30]
                signal=evaluate(symbol,frame,settings.min_signal_score,settings.min_relative_volume,
                                settings.min_rr,settings.max_extension_atr)
                if signal is None:
                    rejection=diagnose_rejection(symbol,frame,settings.min_signal_score,
                        settings.min_relative_volume,settings.min_rr,settings.max_extension_atr)
                else:
                    metrics.update({"quality_score":signal.score,"adx":signal.adx,"rvol":signal.rvol,
                        "atr":signal.atr,"direction":signal.direction,"setup":signal.setup,
                        "entry":signal.entry,"stop":signal.stop,"stop_distance":abs(signal.entry-signal.stop),"target1":signal.target1,
                        "target2":signal.target2,"rr":signal.rr,
                        "market_regime":"TRENDING" if signal.adx>=20 else "RANGE_OR_WEAK_TREND"})
                    key=(signal.symbol,signal.direction)
                    if key in last_alert and time.time()-last_alert[key]<settings.signal_cooldown_minutes*60:
                        rejection="SIGNAL_COOLDOWN_ACTIVE"; signal=None
                    else:
                        message=format_signal(signal)
                        try:
                            inserted=await store.save_signal(signal,message,metrics)
                            state["database_connected"]=bool(store.pool); state["database_error"]=None
                        except Exception as db_exc:
                            state["database_connected"]=False; state["database_error"]=str(db_exc)
                            try:
                                await store.record_health("database","SIGNAL_PERSISTENCE_FAILED",str(db_exc),"ERROR",symbol)
                            except Exception: pass
                            inserted=True
                            sent=await send_telegram(message)
                            if sent: state["alerts_sent"]+=1
                        if not inserted:
                            rejection="DUPLICATE_SIGNAL_ALREADY_RECORDED"; signal=None
                        else:
                            for old_trade,event in trade_manager.register(signal):
                                asyncio.create_task(_send_lifecycle(copy.deepcopy(old_trade),event))
                            await _persist_trade_state()
                            last_alert[key]=time.time(); state["signals"]+=1
                            if not store.pool:
                                sent=await send_telegram(message)
                                if sent: state["alerts_sent"]+=1
                            log.info("signal %s %s score=%.1f",signal.symbol,signal.direction,signal.score)
        await store.save_evaluation(symbol,candle_ts,accepted=signal is not None,
            direction=signal.direction if signal else None,
            quality_score=signal.score if signal else metrics.get("quality_score"),
            rejection_reason=None if signal else rejection,metrics=metrics)
        await store.upsert_symbol_status(symbol,last_evaluated_at=now,last_candle_at=candle_ts,
            last_price=metrics.get("close"),last_signal_direction=signal.direction if signal else None,
            last_quality_score=signal.score if signal else metrics.get("quality_score"),
            last_rejection_reason=None if signal else rejection,
            feed_status=("stale" if rejection=="STALE_COMPLETED_CANDLE" else
                         "spread_veto" if rejection=="SPREAD_ABOVE_LIMIT" else "active"),
            status_payload={"spread_bps":symbol_spread_bps.get(symbol),"metrics":metrics})
    except Exception as exc:
        state["last_error"]=str(exc)
        log.exception("signal evaluation failed for %s",symbol)
        try: await store.record_health("evaluation","SYMBOL_EVALUATION_ERROR",str(exc),"ERROR",symbol,
                                       {"candle_ts":str(candle_ts)})
        except Exception: log.exception("Could not persist evaluation error")

async def _start_stream(instruments):
    global streamer,loop
    if not settings.upstox_access_token:
        state["last_error"]="UPSTOX_ACCESS_TOKEN is not configured"; return
    try:
        import upstox_client
        cfg=upstox_client.Configuration(); cfg.access_token=settings.upstox_access_token
        api=upstox_client.ApiClient(cfg)
        streamer=upstox_client.MarketDataStreamerV3(api,instruments,settings.subscription_mode)
        streamer.on("message",_on_message)
        def on_stream_open(*_):
            state.update(stream_connected=True,last_error=None)
            asyncio.run_coroutine_threadsafe(store.record_health("upstox_stream","CONNECTED","Market data stream connected"),loop)
        def on_stream_close(*_):
            state.update(stream_connected=False)
            asyncio.run_coroutine_threadsafe(store.record_health("upstox_stream","DISCONNECTED","Market data stream closed","WARNING"),loop)
        def on_stream_error(error):
            state.update(last_error=str(error),stream_connected=False)
            asyncio.run_coroutine_threadsafe(store.record_health("upstox_stream","STREAM_ERROR",str(error),"ERROR"),loop)
        streamer.on("open",on_stream_open)
        streamer.on("close",on_stream_close)
        streamer.on("error",on_stream_error)
        streamer.auto_reconnect(True,1,10)
        loop=asyncio.get_running_loop()
        await asyncio.to_thread(streamer.connect)
    except Exception as exc:
        state["last_error"]=str(exc); state["stream_connected"]=False
        log.exception("Upstox stream stopped")

async def _outbox_loop():
    while True:
        try:
            item=await store.claim_outbox()
        except Exception as exc:
            state["database_connected"]=False; state["database_error"]=str(exc)
            log.exception("Telegram outbox database read failed")
            await asyncio.sleep(5); continue
        if item is None:
            await asyncio.sleep(2); continue
        try:
            sent=await send_telegram(item["message"])
            await store.finish_outbox(item,sent,None if sent else "Telegram not configured")
            if sent: state["alerts_sent"]+=1
        except Exception as exc:
            try:
                await store.finish_outbox(item,False,exc)
            except Exception as db_exc:
                state["database_connected"]=False; state["database_error"]=str(db_exc)
                log.exception("Could not persist Telegram retry state")
            log.warning("Telegram outbox retry scheduled: %s",exc)

async def _daily_report_loop():
    while True:
        try:
            now=datetime.now(IST)
            if now.weekday()<5 and now.time()>=datetime.strptime(settings.market_close,"%H:%M").time():
                await store.refresh_daily_stats(now.date())
        except Exception as exc:
            log.exception("Daily analytics refresh failed")
            try: await store.record_health("analytics","DAILY_REPORT_FAILED",str(exc),"ERROR")
            except Exception: pass
        await asyncio.sleep(300)

async def _market_loop():
    try:
        instruments,rejected=await load_universe(settings.watchlist_limit)
        instruments=instruments[:settings.max_subscriptions]
        state["universe_active"]=len(instruments); state["universe_rejected"]=rejected
        for rejected_symbol,reject_reason in rejected.items():
            try:
                await store.upsert_symbol_status(rejected_symbol,active=False,feed_status="unresolved_contract",
                    last_rejection_reason="UNRESOLVED_CONTRACT",
                    status_payload={"reason":reject_reason})
                await store.record_health("universe","UNRESOLVED_CONTRACT",reject_reason,"WARNING",rejected_symbol)
            except Exception: log.exception("Could not persist unresolved symbol status: %s",rejected_symbol)
        key_to_symbol.update({x["instrument_key"]:x["symbol"] for x in instruments})
        key_to_volume_symbol.update({x["volume_key"]:x["symbol"] for x in instruments if x.get("volume_key")})
        symbol_volume_key.update({x["symbol"]:x["volume_key"] for x in instruments if x.get("volume_key")})
        symbol_kind.update({x["symbol"]:x["kind"] for x in instruments})
        semaphore=asyncio.Semaphore(8); rate_lock=asyncio.Lock(); next_request=[0.0]; ready=[]
        async def limited_backfill(key,interval):
            async with semaphore:
                async with rate_lock:
                    now=asyncio.get_running_loop().time()
                    delay=max(0.0,next_request[0]-now)
                    if delay: await asyncio.sleep(delay)
                    next_request[0]=asyncio.get_running_loop().time()+0.13
                return await backfill_symbol(key,settings.upstox_access_token,interval)
        async def warm(item):
            try:
                rows5,rows1=await asyncio.gather(
                    limited_backfill(item["instrument_key"],"5"),
                    limited_backfill(item["instrument_key"],"1"))
                if item.get("volume_key"):
                    vrows5,vrows1=await asyncio.gather(
                        limited_backfill(item["volume_key"],"5"),
                        limited_backfill(item["volume_key"],"1"))
                    def with_proxy_volume(price_rows,volume_rows):
                        volumes={str(row[0]):float(row[5] or 0) for row in volume_rows}
                        return [[*row[:5],volumes.get(str(row[0]),float(row[5] or 0)),*row[6:]]
                                for row in price_rows]
                    rows5=with_proxy_volume(rows5,vrows5)
                    rows1=with_proxy_volume(rows1,vrows1)
                builder.seed(item["symbol"],5,rows5)
                builder.seed(item["symbol"],1,rows1)
                try:
                    await store.upsert_symbol_status(item["symbol"],instrument_key=item["instrument_key"],
                        active=True,feed_status="warmed",status_payload={"history_5m":len(builder.frame(item["symbol"],5)),
                        "history_1m":len(builder.frame(item["symbol"],1))})
                except Exception: log.exception("Could not persist warmed symbol status: %s",item["symbol"])
                if len(builder.frame(item["symbol"],5))>=220 and len(builder.frame(item["symbol"],1))>=25:
                    ready.append(item["symbol"])
                else:
                    state["backfill_failed"].append(item["symbol"]+": insufficient completed 1m/5m history")
            except Exception as exc:
                state["backfill_failed"].append(item["symbol"]+": "+str(exc))
                try:
                    await store.upsert_symbol_status(item["symbol"],instrument_key=item.get("instrument_key"),
                        active=False,feed_status="backfill_failed",last_rejection_reason="HISTORICAL_BACKFILL_FAILED",
                        status_payload={"error":str(exc)[:500]})
                    await store.record_health("backfill","HISTORY_BACKFILL_FAILED",str(exc),"ERROR",item["symbol"])
                except Exception: log.exception("Could not persist backfill failure: %s",item["symbol"])
                log.warning("backfill failed %s: %s",item["symbol"],exc)
        if settings.upstox_access_token:
            await asyncio.gather(*(warm(x) for x in instruments))
        state["backfill_ready"]=len(ready)
        state["backfill_complete"]=bool(ready)
        if not ready: state["last_error"]="No symbols completed the 220-bar historical warm-up; feed held not-ready"
        stream_keys=[x["instrument_key"] for x in instruments]
        stream_keys.extend(x["volume_key"] for x in instruments if x.get("volume_key"))
        await _start_stream(stream_keys[:settings.max_subscriptions])
    except Exception as exc:
        state["last_error"]=str(exc)
        try: await store.record_health("runtime","MARKET_INITIALIZATION_FAILED",str(exc),"ERROR")
        except Exception: pass
        log.exception("Market-data initialization failed")

@asynccontextmanager
async def lifespan(app:FastAPI):
    try:
        await store.connect()
        state["database_connected"]=bool(store.pool)
    except Exception as exc:
        state["database_error"]=str(exc); state["database_connected"]=False
        log.exception("Database unavailable; market-data processing will continue without persistence")
    global run_id
    instance_id=f"{socket.gethostname()}:{os.getpid()}"
    try:
        run_id=await store.start_run(instance_id,{"signal_only":True,"orders_enabled":False})
        await store.record_health("runtime","BOT_STARTED","Bot process started",payload={"instance_id":instance_id})
    except Exception: log.exception("Could not record bot startup")
    task=asyncio.create_task(_market_loop()) if settings.enable_market_stream else None
    try:
        trade_manager.restore(await store.load_trade_snapshot())
    except Exception as exc:
        state["database_error"]=str(exc)
        log.exception("Could not restore virtual trade lifecycle state")
    outbox_task=asyncio.create_task(_outbox_loop()) if store.pool and settings.telegram_bot_token and settings.telegram_chat_id else None
    daily_task=asyncio.create_task(_daily_report_loop()) if store.pool else None
    if not settings.enable_market_stream: state["last_error"]="Market stream disabled by configuration"
    state["ready"]=True
    yield
    state["ready"]=False
    if streamer:
        try: streamer.disconnect()
        except Exception: pass
    for background in (task,outbox_task,daily_task):
        if background:
            background.cancel()
            try: await background
            except asyncio.CancelledError: pass
    try:
        await store.record_health("runtime","BOT_STOPPING","Bot process stopping")
        await store.stop_run(run_id,"application_shutdown",{"signals":state["signals"],"ticks":state["ticks"]})
    except Exception: log.exception("Could not persist shutdown record")
    await store.close()

app=FastAPI(title="Upstox Momentum Hunter",version="1.2.0",lifespan=lifespan)
@app.get("/ping")
async def ping(): return {"ok":True}
@app.get("/health")
async def health():
    return {"ok":True,"ready":state["ready"],"stream_connected":state["stream_connected"],
      "last_tick":state["last_tick"],"last_price_tick":state["last_price_tick"],"ticks":state["ticks"],"signals":state["signals"],
      "universe_active":state["universe_active"],"last_error":state["last_error"]}
def _market_session_active(now):
    return now.weekday() < 5 and datetime.strptime(settings.market_open,"%H:%M").time() <= now.time() <= datetime.strptime(settings.market_close,"%H:%M").time()

@app.get("/ready")
async def ready():
    age=(datetime.now(IST)-datetime.fromisoformat(state["last_price_tick"])).total_seconds() if state["last_price_tick"] else None
    feed_ok=(not _market_session_active(datetime.now(IST))) or (age is not None and age <= settings.stale_feed_seconds)
    stale_now=not feed_ok
    if stale_now != state["feed_stale"]:
        state["feed_stale"]=stale_now
        try:
            await store.record_health("market_feed","STALE_FEED" if stale_now else "FEED_RECOVERED",
                "Price feed exceeded freshness threshold" if stale_now else "Price feed freshness recovered",
                "ERROR" if stale_now else "INFO",payload={"feed_age_seconds":age})
        except Exception: log.exception("Could not persist feed freshness transition")
    ok=state["ready"] and (not settings.enable_market_stream or
       (state["universe_active"]>0 and state["backfill_complete"] and state["stream_connected"] and feed_ok))
    reason=("ready" if ok else "market feed stale or not yet observed" if not feed_ok else
            "stream, universe or historical warm-up incomplete")
    state["readiness_reason"]=reason
    return {"ready":ok,"reason":reason,"feed_age_seconds":age,
            "stream_connected":state["stream_connected"],"backfill_complete":state["backfill_complete"],
            "backfill_ready":state["backfill_ready"],"universe_active":state["universe_active"],
            "last_error":state["last_error"]}
@app.get("/analytics")
async def analytics():
    return {"summary":await store.analytics_summary(),"daily":await store.daily_stats(30),
            "signal_only":True,"broker_confirmed_fills":False}

@app.get("/status")
async def status():
    age=(datetime.now(IST)-datetime.fromisoformat(state["last_price_tick"])).total_seconds() if state["last_price_tick"] else None
    return {**state,"feed_age_seconds":age,"feed_stale":_market_session_active(datetime.now(IST)) and (age is None or age>settings.stale_feed_seconds),
      "candle_state":builder.snapshot(),"active_signal_lifecycles":len(trade_manager.active),
      "history_refreshing":sorted(refreshing_symbols),"spread_bps":symbol_spread_bps,
      "database_connected":state["database_connected"],"database_error":state["database_error"],
      "analytics":await store.analytics_summary(),
      "signal_only":True,"orders_enabled":False}
