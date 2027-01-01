from __future__ import annotations
import asyncio, json, logging, time
from contextlib import asynccontextmanager
from datetime import datetime, time as dtime
from zoneinfo import ZoneInfo
from fastapi import FastAPI
from app.config import settings
from app.universe import load_universe
from app.candles import CandleBuilder
from app.engines import evaluate
from app.alerts import send_telegram, format_signal
from app.store import Store

logging.basicConfig(level=settings.log_level.upper(),format="%(asctime)s %(levelname)s %(name)s %(message)s")
log=logging.getLogger("momentum-hunter")
IST=ZoneInfo("Asia/Kolkata")
state={"ready":False,"stream_connected":False,"last_tick":None,"last_error":None,
       "universe_active":0,"universe_rejected":{},"signals":0,"ticks":0}
builder=CandleBuilder()
store=Store()
streamer=None
loop=None
last_alert={}

def _walk(obj):
    if isinstance(obj,dict):
        yield obj
        for v in obj.values(): yield from _walk(v)
    elif isinstance(obj,list):
        for v in obj: yield from _walk(v)

def _extract_tick(message):
    """Normalize SDK V3 dict/protobuf-converted payload; tolerate single or batched feeds."""
    if isinstance(message,str):
        try: message=json.loads(message)
        except ValueError: return []
    out=[]
    for root in _walk(message):
        ltpc=root.get("ltpc") if isinstance(root,dict) else None
        if not isinstance(ltpc,dict): continue
        price=ltpc.get("ltp")
        if price is None: continue
        # SDK versions expose cumulative volume as vtt in marketFF or total traded volume.
        volume=root.get("vtt",root.get("volume"))
        if volume is None:
            for candidate in _walk(root):
                if candidate is not root and candidate.get("vtt") is not None:
                    volume=candidate["vtt"]; break
        key=root.get("instrument_key") or root.get("instrumentKey")
        if key: out.append((key,float(price),float(volume) if volume is not None else None))
    # de-duplicate repeated nested references
    return list({x[0]:x for x in out}.values())

def _on_message(message):
    global loop
    if loop and not loop.is_closed():
        loop.call_soon_threadsafe(_handle_message,message)

def _handle_message(message):
    now=datetime.now(IST); state["last_tick"]=now.isoformat()
    for key,price,volume in _extract_tick(message):
        symbol=key_to_symbol.get(key)
        if not symbol: continue
        state["ticks"]+=1
        closed=builder.on_tick(symbol,price,volume,now)
        for minutes,candle in closed:
            if minutes==5:
                asyncio.create_task(_evaluate_symbol(symbol,candle.start))

async def _evaluate_symbol(symbol,candle_ts):
    frame=builder.frame(symbol,5)
    if frame.empty: return
    try:
        s=evaluate(symbol,frame,settings.min_signal_score,settings.min_relative_volume,
                   settings.min_rr,settings.max_extension_atr)
        if not s: return
        k=(s.symbol,s.direction)
        if k in last_alert and time.time()-last_alert[k]<settings.signal_cooldown_minutes*60: return
        inserted=await store.save_signal(s)
        if not inserted: return
        await send_telegram(format_signal(s))
        last_alert[k]=time.time(); state["signals"]+=1
        log.info("signal %s %s score=%.1f",s.symbol,s.direction,s.score)
    except Exception:
        log.exception("signal evaluation failed for %s",symbol)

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
    except Exception as e:
        state["last_error"]=str(e); state["stream_connected"]=False
        log.exception("Upstox stream stopped")

async def _market_loop():
    try:
        instruments,rejected=await load_universe(settings.watchlist_limit)
        state["universe_active"]=len(instruments); state["universe_rejected"]=rejected
        global key_to_symbol
        key_to_symbol={x["instrument_key"]:x["symbol"] for x in instruments}
        # Subscription limits are enforced conservatively; default max 1500 full-feed keys.
        instruments=instruments[:settings.max_subscriptions]
        await _start_stream([x["instrument_key"] for x in instruments])
    except Exception as e:
        state["last_error"]=str(e); log.exception("Market-data initialization failed")

@asynccontextmanager
async def lifespan(app: FastAPI):
    await store.connect()
    task=None
    if settings.enable_market_stream: task=asyncio.create_task(_market_loop())
    else: state["last_error"]="Market stream disabled by configuration"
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

app=FastAPI(title="Upstox Momentum Hunter",version="1.0.0",lifespan=lifespan)

@app.get("/ping")
async def ping():
    return {"ok":True}

@app.get("/health")
async def health():
    return {"ok":True,"ready":state["ready"],"stream_connected":state["stream_connected"],
            "last_tick":state["last_tick"],"ticks":state["ticks"],"signals":state["signals"],
            "universe_active":state["universe_active"],"last_error":state["last_error"]}

@app.get("/ready")
async def ready():
    ok=state["ready"] and (not settings.enable_market_stream or state["universe_active"]>0)
    return {"ready":ok,"stream_connected":state["stream_connected"],"last_error":state["last_error"]}

@app.get("/status")
async def status():
    age=None
    if state["last_tick"]:
        age=(datetime.now(IST)-datetime.fromisoformat(state["last_tick"])).total_seconds()
    return {**state,"feed_age_seconds":age,"feed_stale":age is None or age>settings.stale_feed_seconds,
            "candle_state":builder.snapshot(),"signal_only":True,"orders_enabled":False}
