from __future__ import annotations
from dataclasses import dataclass, asdict
from datetime import datetime
import math
import pandas as pd
from app.indicators import enrich

@dataclass
class Decision:
    symbol: str
    direction: str
    score: float
    setup: str
    entry: float
    stop: float
    target1: float
    target2: float
    rr: float
    atr: float
    rvol: float
    adx: float
    vwap: float
    ema9: float
    ema21: float
    macd_hist: float
    liquidity: str
    cvd: str
    structure: str
    momentum: str
    timestamp: str
    reasons: list[str]
    def json(self): return asdict(self)

def evaluate(symbol: str, frame: pd.DataFrame, min_score=70, min_rvol=1.5,
             min_rr=1.5, max_extension=1.25) -> Decision | None:
    if len(frame) < 220: return None
    d=enrich(frame)
    x=d.iloc[-1]; p=d.iloc[-2]
    if x[["atr","rvol","ema9","ema21","macd_hist","adx","vwap"]].isna().any(): return None
    if x.close <= 0 or x.atr <= 0 or x.volume <= 0: return None
    direction = "LONG" if x.close > x.donchian_high and x.ema9 > x.ema21 and x.macd_hist > 0 else (
        "SHORT" if x.close < x.donchian_low and x.ema9 < x.ema21 and x.macd_hist < 0 else "")
    if not direction: return None
    sign=1 if direction=="LONG" else -1
    reasons=[]
    # Engine 1: primary discovery, 45 points. Correlated momentum measures are grouped.
    squeeze_release=bool(p.squeeze or x.squeeze or (x.bb_width_pct < .25))
    e1a=10 if squeeze_release and x.bb_width > p.bb_width else 5 if x.bb_width > p.bb_width else 0
    e1b=10 if sign*x.macd_accel > 0 and sign*x.macd_hist > 0 else 5 if sign*x.macd_hist > 0 else 0
    e1c=min(10,max(0,10*(float(x.rvol)-1)/max(min_rvol-1,.1)))
    e1d=10 if sign*(x.close-x.donchian_high if sign>0 else x.donchian_low-x.close) >= 0 and x.range_atr >= 1.0 else 5 if x.range_atr>=.8 else 0
    e1e=5 if (x.close_location>=.7 if sign>0 else x.close_location<=.3) else 0
    e1=e1a+e1b+e1c+e1d+e1e
    if e1 >= 25: reasons.append("volatility/momentum expansion")
    # Engine 2: structure and entry, 30 points. Estimated CVD is never presented as exchange aggressor data.
    prior_low=float(d.low.iloc[-8:-1].min()); prior_high=float(d.high.iloc[-8:-1].max())
    sweep_reclaim=(float(d.low.iloc[-2])<prior_low and x.close>prior_low) if sign>0 else (float(d.high.iloc[-2])>prior_high and x.close<prior_high)
    sweep_pts=8 if sweep_reclaim else 0
    cvd_now=float(x.cvd); cvd_prev=float(d.cvd.iloc[-5]) if len(d)>5 else 0
    cvd_ok=sign*(cvd_now-cvd_prev)>0
    cvd_pts=7 if cvd_ok else 0
    structure_ok=(x.close>p.high and x.close>x.ema9) if sign>0 else (x.close<p.low and x.close<x.ema9)
    structure_pts=10 if structure_ok else 4 if (x.close>x.ema9 if sign>0 else x.close<x.ema9) else 0
    displacement=bool(x.range_atr>=1.0 and (x.close_location>=.65 if sign>0 else x.close_location<=.35))
    displacement_pts=5 if displacement else 0
    e2=sweep_pts+cvd_pts+structure_pts+displacement_pts
    # A missing sweep/CVD is not a veto; structural confirmation is still needed.
    if structure_ok: reasons.append("MSS/BOS-style close confirmation")
    if cvd_ok: reasons.append("estimated tick-rule CVD supports direction")
    # Engine 3: trend confirmation, 25 points.
    ema_pts=7 if (x.ema9>x.ema21 if sign>0 else x.ema9<x.ema21) else 0
    vwap_pts=7 if (x.close>x.vwap if sign>0 else x.close<x.vwap) else 0
    adx_pts=7 if x.adx>=20 and (x.di_plus>x.di_minus if sign>0 else x.di_minus>x.di_plus) else 3 if x.adx>=16 else 0
    continuation_pts=4 if (x.close>d.close.iloc[-4] if sign>0 else x.close<d.close.iloc[-4]) else 0
    e3=ema_pts+vwap_pts+adx_pts+continuation_pts
    score=round(e1+e2+e3,1)
    if score < min_score or x.rvol < min_rvol or not structure_ok: return None
    # Do not chase a candle already extended far from the fast EMA.
    extension=abs(float(x.close-x.ema9))/float(x.atr)
    if extension>max_extension: return None
    # Stop combines structural invalidation and ATR floor; never widen beyond 1.8 ATR.
    swing=float(d.low.iloc[-4:].min()) if sign>0 else float(d.high.iloc[-4:].max())
    atr_stop=float(x.close-sign*1.2*x.atr)
    stop=swing if (sign*(x.close-swing)>0 and abs(x.close-swing)<=1.8*x.atr) else atr_stop
    risk=abs(float(x.close-stop))
    if risk<=0: return None
    target1=float(x.close+sign*1.5*risk); target2=float(x.close+sign*2.5*risk)
    rr=abs(target2-float(x.close))/risk
    if rr<min_rr: return None
    return Decision(symbol,direction,score,"SQUEEZE_RELEASE_BREAKOUT" if squeeze_release else "MOMENTUM_BREAKOUT",
        float(x.close),float(stop),target1,target2,round(rr,2),float(x.atr),float(x.rvol),float(x.adx),
        float(x.vwap),float(x.ema9),float(x.ema21),float(x.macd_hist),
        "SWEEP_RECLAIM" if sweep_reclaim else "NO_CONFIRMED_SWEEP",
        "ESTIMATED_TICK_RULE_CONFIRMED" if cvd_ok else "ESTIMATED_TICK_RULE_UNCONFIRMED",
        "MSS_BOS_CONFIRMED" if structure_ok else "UNCONFIRMED",
        "EXPANDING" if x.range_atr>=1 else "MODERATE",str(frame.index[-1]),reasons)
