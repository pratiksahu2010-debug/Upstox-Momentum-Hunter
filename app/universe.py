"""Resolve logical watchlist symbols against Upstox's daily instrument master.

Stocks are subscribed as NSE cash underlyings only when an active NSE_FO FUT
contract exists in today's BOD master. Index symbols are resolved independently.
"""
from __future__ import annotations
import logging
from datetime import datetime, timezone
import httpx

log = logging.getLogger(__name__)
MASTER_URL = "https://assets.upstox.com/market-quote/instruments/exchange/complete.json.gz"

WATCHLIST = [
"NIFTY","BANKNIFTY","FINNIFTY","MIDCPNIFTY","NIFTYNXT50",
"HDFCBANK","ICICIBANK","SBIN","AXISBANK","KOTAKBANK","INDUSINDBK","BANKBARODA","CANBK","PNB","UNIONBANK","FEDERALBNK","IDFCFIRSTB","AUBANK","BANDHANBNK","BANKINDIA","RBLBANK","YESBANK","INDIANB","UJJIVANSFB","CUB","BAJFINANCE","BAJAJFINSV","SHRIRAMFIN","CHOLAFIN","MUTHOOTFIN","MANAPPURAM","PFC","RECLTD","JIOFIN","LICHSGFIN",
"RELIANCE","LT","INFY","TCS","HCLTECH","WIPRO","TECHM","BHARTIARTL","ITC","HINDUNILVR","MARUTI","M&M","TMPV","SUNPHARMA","CIPLA","DRREDDY","DIVISLAB","APOLLOHOSP","ASIANPAINT","TITAN",
"TATASTEEL","JSWSTEEL","HINDALCO","VEDL","COALINDIA","ONGC","BPCL","IOC","NTPC","POWERGRID","ADANIENT","ADANIPORTS","ADANIPOWER","AMBUJACEM","ULTRACEMCO",
"BSE","MCX","DIXON","POLYCAB","PERSISTENT","TRENT","BEL","HAL","BHEL","RVNL","IRFC","HUDCO","MAZDOCK","SOLARINDS","LAURUSLABS","GLENMARK","BIOCON","GODREJPROP","APLAPOLLO","SAIL",
"CUPID","GROWW","HBLENGINE","LLOYDSME","TDPOWERS","WOCKPHARMA","COROMANDEL","DATAPATN","NAVINFLUOR","SYRMA"
]
INDEX_ALIASES = {"NIFTY":"Nifty 50","BANKNIFTY":"Nifty Bank","FINNIFTY":"Nifty Fin Service","MIDCPNIFTY":"Nifty Midcap 100","NIFTYNXT50":"Nifty Next 50"}

async def load_universe(limit: int = 100) -> tuple[list[dict], dict]:
    async with httpx.AsyncClient(timeout=45, follow_redirects=True) as client:
        response = await client.get(MASTER_URL)
        response.raise_for_status()
        rows = response.json()
    if not isinstance(rows, list):
        raise ValueError("Unexpected Upstox instrument-master format")
    today_ms = int(datetime.now(timezone.utc).timestamp() * 1000)
    active_futures = {}
    for row in rows:
        if row.get("segment") == "NSE_FO" and row.get("instrument_type") == "FUT":
            expiry = row.get("expiry")
            try:
                valid = expiry is None or int(expiry) >= today_ms
            except (TypeError, ValueError):
                valid = False
            if valid:
                active_futures[row.get("underlying_symbol", "")] = row
    equities = {r.get("trading_symbol"): r for r in rows
                if r.get("segment") == "NSE_EQ" and r.get("instrument_type") == "EQ"
                and r.get("security_type", "NORMAL") == "NORMAL"}
    indices = {r.get("trading_symbol"): r for r in rows
               if r.get("segment") == "NSE_INDEX" and r.get("instrument_type") == "INDEX"}
    selected, rejected = [], {}
    for symbol in WATCHLIST[:limit]:
        if symbol in INDEX_ALIASES:
            row = indices.get(INDEX_ALIASES[symbol])
            if row:
                selected.append({"symbol": symbol, "instrument_key": row["instrument_key"], "kind": "INDEX"})
            else:
                rejected[symbol] = "index key not present in current master"
            continue
        future = active_futures.get(symbol)
        cash = equities.get(symbol)
        if future and cash and future.get("underlying_key") == cash.get("instrument_key"):
            selected.append({"symbol": symbol, "instrument_key": cash["instrument_key"], "kind": "EQUITY",
                             "fo_future_key": future.get("instrument_key")})
        else:
            rejected[symbol] = "no active NSE_FO FUT + matching NSE_EQ underlying in current master"
    if not selected:
        raise RuntimeError("No logical watchlist instruments passed current instrument-master validation")
    log.info("Universe resolved: %d active, %d rejected", len(selected), len(rejected))
    return selected, rejected
