from __future__ import annotations
from collections import defaultdict, deque
from dataclasses import dataclass
from datetime import datetime,timedelta
from zoneinfo import ZoneInfo
import pandas as pd
IST=ZoneInfo("Asia/Kolkata")

@dataclass
class Candle:
    start: datetime
    open: float
    high: float
    low: float
    close: float
    volume: float=0.0
    ticks: int=0
    delta_volume: float=0.0

class CandleBuilder:
    def __init__(self, max_rows=500):
        self.max_rows=max_rows
        self.current={}
        self.history=defaultdict(lambda: deque(maxlen=max_rows))
        self.last_price={}
        self.last_cum_volume={}
    def seed(self, symbol: str, minutes: int, rows: list):
        """Seed completed historical candles; rows are [timestamp,o,h,l,c,volume,...]."""
        key=(symbol,minutes)
        existing={x.start for x in self.history[key]}
        for row in sorted(rows,key=lambda r:r[0]):
            ts=pd.Timestamp(row[0]).to_pydatetime().astimezone(IST)
            ts=ts.replace(second=0,microsecond=0)
            if ts in existing or ts+timedelta(minutes=minutes)>datetime.now(IST): continue
            self.history[key].append(Candle(ts,float(row[1]),float(row[2]),float(row[3]),
                float(row[4]),float(row[5] or 0),0,0.0))
            existing.add(ts)
        self.history[key]=deque(sorted(self.history[key],key=lambda x:x.start),maxlen=self.max_rows)
    def on_tick(self, symbol: str, price: float, cumulative_volume: float|None, ts: datetime):
        if price<=0: return []
        ts=ts.astimezone(IST)
        signed_volume=0.0
        if cumulative_volume is not None:
            old=self.last_cum_volume.get(symbol)
            if old is not None and cumulative_volume>=old:
                dv=cumulative_volume-old
                prev=self.last_price.get(symbol,price)
                signed_volume=dv if price>prev else -dv if price<prev else 0.0
            self.last_cum_volume[symbol]=cumulative_volume
        self.last_price[symbol]=price
        closed=[]
        for minutes in (1,5):
            start=ts.replace(second=0,microsecond=0)
            start=start.replace(minute=(start.minute//minutes)*minutes)
            key=(symbol,minutes); cur=self.current.get(key)
            if cur is None or cur.start!=start:
                if cur is not None:
                    self.history[key].append(cur)
                    closed.append((minutes,cur))
                self.current[key]=Candle(start,price,price,price,price,0.0,1,0.0)
                cur=self.current[key]
            cur.high=max(cur.high,price); cur.low=min(cur.low,price); cur.close=price
            cur.ticks+=1
            cur.volume+=abs(signed_volume)
            cur.delta_volume+=signed_volume
        return closed
    def frame(self,symbol,minutes=5):
        rows=list(self.history[(symbol,minutes)])
        if not rows: return pd.DataFrame()
        return pd.DataFrame([{"open":x.open,"high":x.high,"low":x.low,"close":x.close,
             "volume":x.volume,"ticks":x.ticks,"delta_volume":x.delta_volume} for x in rows],
             index=pd.DatetimeIndex([x.start for x in rows],name="timestamp"))
    def snapshot(self):
        return {"symbols_with_history":len({k[0] for k in self.history if self.history[k]}),
                "active_builders":len(self.current)}
