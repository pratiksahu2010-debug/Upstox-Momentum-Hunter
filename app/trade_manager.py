from __future__ import annotations
from dataclasses import dataclass
from app.indicators import enrich

@dataclass
class PaperTrade:
    symbol:str; direction:str; entry:float; stop:float; target1:float; target2:float
    risk:float; remaining_fraction:float=1.0; target1_booked:bool=False
    best_price:float=0.0; status:str="OPEN"

class TradeManager:
    """Virtual signal lifecycle only. It never creates broker orders or positions."""
    def __init__(self): self.active={}
    def register(self,s):
        key=(s.symbol,s.direction)
        if key not in self.active:
            self.active[key]=PaperTrade(s.symbol,s.direction,s.entry,s.stop,s.target1,s.target2,
                abs(s.entry-s.stop),1.0,False,s.entry)
    def on_bar(self,symbol,candle,frame):
        events=[]
        if frame is None or len(frame)<25: return events
        d=enrich(frame); x=d.iloc[-1]
        for key,t in list(self.active.items()):
            if t.symbol!=symbol or t.status!="OPEN": continue
            long=t.direction=="LONG"; sign=1 if long else -1
            # Conservative intrabar ordering: if both stop and target touched, assume stop first.
            stopped=(candle.low<=t.stop) if long else (candle.high>=t.stop)
            if stopped:
                t.status="STOPPED"; events.append((t,"STOP_INVALIDATED")); del self.active[key]; continue
            reached=(candle.high>=t.target1) if long else (candle.low<=t.target1)
            if reached and not t.target1_booked:
                t.target1_booked=True; t.remaining_fraction=.5
                t.stop=t.entry
                events.append((t,"TARGET1_PARTIAL_50_BREAKEVEN"))
            t.best_price=max(t.best_price,candle.high) if long else min(t.best_price,candle.low)
            # Trail only after target 1; EMA9/ATR trail is direction-aware and never loosens.
            if t.target1_booked and x.atr>0:
                candidate=float(x.ema9-sign*0.8*x.atr)
                t.stop=max(t.stop,candidate) if long else min(t.stop,candidate)
            target2=(candle.high>=t.target2) if long else (candle.low<=t.target2)
            if target2:
                t.status="TARGET2"; events.append((t,"TARGET2_REACHED")); del self.active[key]; continue
            trend_failed=(candle.close<x.vwap and candle.close<x.ema9) if long else (
                candle.close>x.vwap and candle.close>x.ema9)
            if trend_failed:
                t.status="MOMENTUM_EXIT"; events.append((t,"MOMENTUM_DETERIORATION_EXIT")); del self.active[key]
        return events
