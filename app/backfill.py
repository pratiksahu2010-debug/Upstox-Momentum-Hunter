from __future__ import annotations
import asyncio
from datetime import date,timedelta
import upstox_client

async def backfill_symbol(instrument_key:str,access_token:str,interval:str="5")->list:
    """Fetch up to one month of completed 5m bars via official Upstox History V3."""
    def fetch():
        cfg=upstox_client.Configuration(); cfg.access_token=access_token
        api=upstox_client.HistoryV3Api(upstox_client.ApiClient(cfg))
        end=date.today(); start=end-timedelta(days=29)
        response=api.get_historical_candle_data1(instrument_key,"minutes",interval,end.isoformat(),start.isoformat())
        return list(response.data.candles or [])
    return await asyncio.to_thread(fetch)
