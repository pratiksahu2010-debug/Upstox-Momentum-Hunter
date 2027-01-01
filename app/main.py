from __future__ import annotations
import asyncio,json,logging,time
from contextlib import asynccontextmanager
from datetime import datetime,timedelta
from zoneinfo import ZoneInfo
from fastapi import FastAPI
from app.config import settings
from app.universe import load_universe
from app.candles import CandleBuilder
from app.engines import evaluate
from app.alerts import send_telegram,format_signal
from app.store import Store
from app.backfill import backfill_symbol

logging.basicConfig(level=settings.log_level.upper(),format="%(asctime)s %(levelname)s %(name)s %(message)s")
log=logging.getLogger("momentum-hunter")
IST=ZoneInfo("Asia/Kolkata")
state={"ready":False,"stream_connected":False,"last_tick":None,"last_error":None,
       "universe_active":0,"universe_rejected":{},"signals":0,"ticks":0,"backfill_complete":False}
builder=CandleBuilder(); store=Store(); streamer=None; loop=None
key_to_symbol={}; symbol_last_tick={}; last_alert={}

def _walk(obj):
    if isinstance(obj,dict):
        yield obj
        for value in obj.values(): yield from _walk(value)
    elif isinstance(obj,list):
        for value in obj: yield from _walk(value)

def _extract_tick(message):
    """Extract per-instrument feeds from the SDK V3 decoded message."""
    if isinstance(message,str):
        try: message=json.loads(message)
        except ValueError: return []
    if not isinstance(message,dict): return []
    feeds=message.get("feeds",{})
    out=[]
    if isinstance(feeds,dict):
        for instrument_key,payload in feeds.items():
            ltpc=None; volume=None; tick_ts=None
            for node in _walk(payload):
                if not isinstance(node,dict): continue
                if isinstance(node.get("ltpc"),dict): ltpc=node["ltpc"]
                if volume is None and node.get("vtt") is not None: volume=node["vtt"]
            if ltpc and ltpc.get("ltp") is not None:
                tick_ts=ltpc.get("ltt")
                out.append((instrument_key,float(ltpc["ltp"]),
                            float(volume) if volume is not None else None,tick_ts))
    # Fallback for SDK releases emitting a flattened per-instrument event.
    if not out:
        for node in _walk(message):
            key=node.get("instrument_key") or node.get("instrumentKey")
            ltpc=node.get("ltpc")
            if key and isinstance(ltpc,dict) and ltpc.get("ltp") is not None:
                out.append((key,float(ltpc["ltp"]),float(node.get("vtt",0)) or None,ltpc.get("ltt")))
    return list({x[0]:x for x in out}.values())

def _tick_datetime(value,received):
    try:
        if value is not None:
            n=int(value)
            return datetime.fromtimestamp(n/1000,IST) if n>10**11 else datetime.fromtimestamp(n,IST)
    except (ValueError,TypeError,OverflowError): pass
    return received

def _on_message(message):
    if loop and not loop.is_closed(): loop.call_soon_threadsafe(_handle_message,message)

def _handle_message(message):
    received=datetime.now(IST)
    for key,price,volume,tick_ts in _extract_tick(message):
        symbol=key_to_symbol.get(key)
        if not symbol: continue
        ts=_tick_datetime(tick_ts,received)
        # Ignore late/duplicate packets; do not rewrite already completed candles.
        previous=symbol_last_tick.get(symbol)
        if previous and ts<=previous: continue
        symbol_last_tick[symbol]=ts
        state["last_tick"]=received.isoformat(); state["ticks"]+=1
        for minutes,candle in builder.on_tick(symbol,price,volume,ts):
            if minutes==5: asyncio.create_task(_evaluate_symbol(symbol,candle.start))

async def _evaluate_symbol(symbol,candle_ts):
    now=datetime.now(IST)
    # Closed bar must have arrived recently; stale/outage bars cannot create fresh alerts.
    if (now-(candle_ts+timedelta(minutes=5))).total_seconds()>settings.stale_feed_seconds*3: return
    frame=builder.frame(symbol,5)
    if frame.empty: return
    try:
        signal=evaluate(symbol,frame,settings.min_signal_score,settings.min_relative_volume,
                        settings.min_rr,settings.max_extension_atr)
        if not signal: return
        key=(signal.symbol,signal.direction)
        if key in last_alert and time.time()-last_alert[key]<settings.signal_cooldown_minutes*60: return
        inserted=await store.save_signal(signal)
        if not inserted: return
        await send_telegram(format_signal(signal))
        last_alert[key]=time.time(); state["signals"]+=1
        log.info("signal %s %s score=%.1f",signal.symbol,signal.direction,signal.score)
    except Exception: log.exception("signal evaluation failed for %s",symbol)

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
        streamer.on("open",lambda *_: state.update(stream_connected=True,last_error=None))
        streamer.on("close",lambda *_: state.update(stream_connected=False))
        streamer.on("error",lambda e: state.update(last_error=str(e),stream_connected=False))
        streamer.auto_reconnect(True,1,10)
        loop=asyncio.get_running_loop()
        await asyncio.to_thread(streamer.connect)
    except Exception as exc:
        state["last_error"]=str(exc); state["stream_connected"]=False
        log.exception("Upstox stream stopped")

async def _market_loop():
    try:
        instruments,rejected=await load_universe(settings.watchlist_limit)
        instruments=instruments[:settings.max_subscriptions]
        state["universe_active"]=len(instruments); state["universe_rejected"]=rejected
        key_to_symbol.update({x["instrument_key"]:x["symbol"] for x in instruments})
        # Warm up the 5-minute indicator history before opening the live stream.
        semaphore=asyncio.Semaphore(8)
        async def warm(item):
            async with semaphore:
                try:
                    rows=await backfill_symbol(item["instrument_key"],settings.upstox_access_token)
                    builder.seed(item["symbol"],5,rows)
                except Exception as exc: log.warning("backfill failed %s: %s",item["symbol"],exc)
        if settings.upstox_access_token:
            await asyncio.gather(*(warm(x) for x in instruments))
            state["backfill_complete"]=True
        await _start_stream([x["instrument_key"] for x in instruments])
    except Exception as exc:
        state["last_error"]=str(exc); log.exception("Market-data initialization failed")

@asynccontextmanager
async def lifespan(app:FastAPI):
    await store.connect()
    task=asyncio.create_task(_market_loop()) if settings.enable_market_stream else None
    if not settings.enable_market_stream: state["last_error"]="Market stream disabled by configuration"
    state["ready"]=True
    yield
    state["ready"]=False
    if streamer:
        try: streamer.disconnect()
        except Exception: pass
    if task:
        task.cancel()
        try: await task
        except asyncio.CancelledError: pass
    await store.close()

app=FastAPI(title="Upstox Momentum Hunter",version="1.1.0",lifespan=lifespan)
@app.get("/ping")
async def ping(): return {"ok":True}
@app.get("/health")
async def health():
    return {"ok":True,"ready":state["ready"],"stream_connected":state["stream_connected"],
      "last_tick":state["last_tick"],"ticks":state["ticks"],"signals":state["signals"],
      "universe_active":state["universe_active"],"last_error":state["last_error"]}
@app.get("/ready")
async def ready():
    ok=state["ready"] and (not settings.enable_market_stream or
       (state["universe_active"]>0 and state["backfill_complete"] and state["stream_connected"]))
    return {"ready":ok,"stream_connected":state["stream_connected"],"backfill_complete":state["backfill_complete"],
            "last_error":state["last_error"]}
@app.get("/status")
async def status():
    age=(datetime.now(IST)-datetime.fromisoformat(state["last_tick"])).total_seconds() if state["last_tick"] else None
    return {**state,"feed_age_seconds":age,"feed_stale":age is None or age>settings.stale_feed_seconds,
      "candle_state":builder.snapshot(),"signal_only":True,"orders_enabled":False}
