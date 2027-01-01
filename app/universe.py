"""Resolve logical watchlist symbols against Upstox's daily instrument master."""
from __future__ import annotations
import gzip,json,logging
from datetime import datetime,timezone
import httpx
log=logging.getLogger(__name__)
MASTER_URL="https://assets.upstox.com/market-quote/instruments/exchange/complete.json.gz"
WATCHLIST=[
"NIFTY","BANKNIFTY","FINNIFTY","MIDCPNIFTY","NIFTYNXT50",
"HDFCBANK","ICICIBANK","SBIN","AXISBANK","KOTAKBANK","INDUSINDBK","BANKBARODA","CANBK","PNB","UNIONBANK","FEDERALBNK","IDFCFIRSTB","AUBANK","BANDHANBNK","BANKINDIA","RBLBANK","YESBANK","INDIANB","UJJIVANSFB","CUB","BAJFINANCE","BAJAJFINSV","SHRIRAMFIN","CHOLAFIN","MUTHOOTFIN","MANAPPURAM","PFC","RECLTD","JIOFIN","LICHSGFIN",
"RELIANCE","LT","INFY","TCS","HCLTECH","WIPRO","TECHM","BHARTIARTL","ITC","HINDUNILVR","MARUTI","M&M","TMPV","SUNPHARMA","CIPLA","DRREDDY","DIVISLAB","APOLLOHOSP","ASIANPAINT","TITAN",
"TATASTEEL","JSWSTEEL","HINDALCO","VEDL","COALINDIA","ONGC","BPCL","IOC","NTPC","POWERGRID","ADANIENT","ADANIPORTS","ADANIPOWER","AMBUJACEM","ULTRACEMCO",
"BSE","MCX","DIXON","POLYCAB","PERSISTENT","TRENT","BEL","HAL","BHEL","RVNL","IRFC","HUDCO","MAZDOCK","SOLARINDS","LAURUSLABS","GLENMARK","BIOCON","GODREJPROP","APLAPOLLO","SAIL",
"CUPID","GROWW","HBLENGINE","LLOYDSME","TDPOWERS","WOCKPHARMA","COROMANDEL","DATAPATN","NAVINFLUOR","SYRMA"]
INDEX_ALIASES={"NIFTY":"Nifty 50","BANKNIFTY":"Nifty Bank","FINNIFTY":"Nifty Fin Service",
"MIDCPNIFTY":"Nifty Midcap Select","NIFTYNXT50":"Nifty Next 50"}

async def load_universe(limit:int=100)->tuple[list[dict],dict]:
    async with httpx.AsyncClient(timeout=45,follow_redirects=True) as client:
        response=await client.get(MASTER_URL); response.raise_for_status()
        raw=response.content
        if raw[:2]==b"\x1f\x8b": raw=gzip.decompress(raw)
        rows=json.loads(raw)
    if not isinstance(rows,list): raise ValueError("Unexpected Upstox instrument-master format")
    now_ms=int(datetime.now(timezone.utc).timestamp()*1000)
    futures={}
    for row in rows:
        if row.get("segment")=="NSE_FO" and row.get("instrument_type")=="FUT":
            try: valid=int(row.get("expiry",0))>=now_ms
            except (TypeError,ValueError): valid=False
            if valid:
                sym=row.get("underlying_symbol","")
                # Prefer the nearest expiry when multiple contracts exist.
                if sym not in futures or int(row.get("expiry",0))<int(futures[sym].get("expiry",0)):
                    futures[sym]=row
    equities={r.get("trading_symbol"):r for r in rows if r.get("segment")=="NSE_EQ"
              and r.get("instrument_type")=="EQ" and r.get("security_type","NORMAL")=="NORMAL"}
    indices={r.get("trading_symbol"):r for r in rows if r.get("segment")=="NSE_INDEX"
             and r.get("instrument_type")=="INDEX"}
    selected=[]; rejected={}
    for symbol in WATCHLIST[:limit]:
        if symbol in INDEX_ALIASES:
            row=indices.get(INDEX_ALIASES[symbol]); future=futures.get(symbol)
            if row and future and future.get("underlying_key")==row.get("instrument_key"):
                selected.append({"symbol":symbol,"instrument_key":row["instrument_key"],"volume_key":future["instrument_key"],
                                 "kind":"INDEX","fo_future_key":future.get("instrument_key")})
            else: rejected[symbol]="index or active NSE_FO FUT mapping not present in current master"
            continue
        future=futures.get(symbol); cash=equities.get(symbol)
        if future and cash and future.get("underlying_key")==cash.get("instrument_key"):
            selected.append({"symbol":symbol,"instrument_key":cash["instrument_key"],"kind":"EQUITY",
                             "fo_future_key":future.get("instrument_key")})
        else: rejected[symbol]="no active NSE_FO FUT + matching NSE_EQ underlying in current master"
    if not selected: raise RuntimeError("No watchlist symbols passed current instrument-master validation")
    log.info("Universe resolved: %d active, %d rejected",len(selected),len(rejected))
    return selected,rejected
