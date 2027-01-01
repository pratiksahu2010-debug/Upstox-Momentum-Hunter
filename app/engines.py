from __future__ import annotations
from dataclasses import dataclass,asdict
import pandas as pd
from app.indicators import enrich

@dataclass
class Decision:
    symbol:str; direction:str; score:float; setup:str; entry:float; stop:float
    target1:float; target2:float; rr:float; atr:float; rvol:float; adx:float
    vwap:float; ema9:float; ema21:float; macd_hist:float; liquidity:str; cvd:str
    structure:str; momentum:str; timestamp:str; reasons:list[str]
    def json(self): return asdict(self)

def _valid_market_frame(frame: pd.DataFrame, expected_minutes: int = 5) -> bool:
    if frame is None or len(frame) < 2 or not isinstance(frame.index, pd.DatetimeIndex):
        return False
    if not frame.index.is_monotonic_increasing or frame.index.has_duplicates:
        return False
    required = ["open", "high", "low", "close", "volume"]
    if any(col not in frame.columns for col in required):
        return False
    values = frame[required].tail(220)
    if values.isna().any().any() or (values[["open","high","low","close"]] <= 0).any().any():
        return False
    if (values.high < values.low).any() or (values.volume < 0).any():
        return False
    idx = frame.index[-220:]
    for left, right in zip(idx[:-1], idx[1:]):
        if left.date() == right.date():
            seconds = (right-left).total_seconds()
            if seconds > expected_minutes*60 and seconds < 6*60*60:
                return False
    return True

def evaluate(symbol:str,frame:pd.DataFrame,min_score=70,min_rvol=1.5,min_rr=1.5,
             max_extension=1.25,engines=("momentum","entry","trend"))->Decision|None:
    if len(frame)<220 or not _valid_market_frame(frame): return None
    d=enrich(frame); x=d.iloc[-1]; p=d.iloc[-2]
    required=["atr","rvol","ema9","ema21","macd_hist","macd_accel","adx","vwap",
             "donchian_high","donchian_low","range_atr","close_location","bb_width"]
    if x[required].isna().any() or p[["bb_width","squeeze"]].isna().any(): return None
    if x.close<=0 or x.atr<=0 or x.volume<=0: return None
    direction="LONG" if x.close>x.donchian_high and x.ema9>x.ema21 and x.macd_hist>0 else (
        "SHORT" if x.close<x.donchian_low and x.ema9<x.ema21 and x.macd_hist<0 else "")
    if not direction: return None
    sign=1 if direction=="LONG" else -1; reasons=[]
    # Engine 1: volatility and directional expansion (45 points).
    squeeze_release=bool(p["squeeze"] or x["squeeze"] or x.bb_width_pct<.25)
    e1a=10 if squeeze_release and x.bb_width>p.bb_width else 5 if x.bb_width>p.bb_width else 0
    e1b=10 if sign*x.macd_accel>0 and sign*x.macd_hist>0 else 5 if sign*x.macd_hist>0 else 0
    e1c=min(10,max(0,10*(float(x.rvol)-1)/max(min_rvol-1,.1)))
    breakout_distance=(x.close-x.donchian_high) if sign>0 else (x.donchian_low-x.close)
    e1d=10 if breakout_distance>=0 and x.range_atr>=1 else 5 if x.range_atr>=.8 else 0
    e1e=5 if (x.close_location>=.7 if sign>0 else x.close_location<=.3) else 0
    e1=e1a+e1b+e1c+e1d+e1e
    if e1>=25: reasons.append("volatility and momentum expansion")
    # Engine 2: optional sweep/CVD plus mandatory structural close (30 points).
    prior_low=float(d.low.iloc[-8:-2].min()); prior_high=float(d.high.iloc[-8:-2].max())
    sweep=(float(d.low.iloc[-2])<prior_low and x.close>prior_low) if sign>0 else (
        float(d.high.iloc[-2])>prior_high and x.close<prior_high)
    cvd_delta=float(x.cvd-d.cvd.iloc[-5]); cvd_ok=sign*cvd_delta>0
    structure_ok=(x.close>p.high and x.close>x.ema9) if sign>0 else (x.close<p.low and x.close<x.ema9)
    displacement=x.range_atr>=1 and (x.close_location>=.65 if sign>0 else x.close_location<=.35)
    e2=(8 if sweep else 0)+(7 if cvd_ok else 0)+(10 if structure_ok else 0)+(5 if displacement else 0)
    if structure_ok: reasons.append("MSS/BOS-style completed-candle confirmation")
    if cvd_ok: reasons.append("estimated tick-rule CVD supports direction")
    # Engine 3: trend and continuation (25 points).
    e3=(7 if (x.ema9>x.ema21 if sign>0 else x.ema9<x.ema21) else 0)
    e3+=(7 if (x.close>x.vwap if sign>0 else x.close<x.vwap) else 0)
    e3+=(7 if x.adx>=20 and (x.di_plus>x.di_minus if sign>0 else x.di_minus>x.di_plus) else 3 if x.adx>=16 else 0)
    e3+=(4 if (x.close>d.close.iloc[-4] if sign>0 else x.close<d.close.iloc[-4]) else 0)
    components={"momentum":(e1,45),"entry":(e2,30),"trend":(e3,25)}
    active=[components[name] for name in engines]
    if not active: raise ValueError("At least one engine must be enabled")
    score=round(sum(points for points,_ in active)/sum(weight for _,weight in active)*100,1)
    if score<min_score or x.rvol<min_rvol or ("entry" in engines and not structure_ok): return None
    if abs(float(x.close-x.ema9))/float(x.atr)>max_extension: return None
    swing=float(d.low.iloc[-4:].min()) if sign>0 else float(d.high.iloc[-4:].max())
    atr_stop=float(x.close-sign*1.2*x.atr)
    swing_distance=abs(float(x.close-swing))
    stop=swing if sign*(x.close-swing)>0 and .5*x.atr<=swing_distance<=1.8*x.atr else atr_stop
    risk=abs(float(x.close-stop))
    if risk<=0: return None
    t1=float(x.close+sign*1.0*risk); t2=float(x.close+sign*2.5*risk)
    rr=abs(t2-float(x.close))/risk
    if rr<min_rr: return None
    return Decision(symbol,direction,score,"SQUEEZE_RELEASE_BREAKOUT" if squeeze_release else "MOMENTUM_BREAKOUT",
      float(x.close),float(stop),t1,t2,round(rr,2),float(x.atr),float(x.rvol),float(x.adx),
      float(x.vwap),float(x.ema9),float(x.ema21),float(x.macd_hist),
      "SWEEP_RECLAIM" if sweep else "NO_CONFIRMED_SWEEP",
      "ESTIMATED_TICK_RULE_CONFIRMED" if cvd_ok else "ESTIMATED_TICK_RULE_UNCONFIRMED",
      "MSS_BOS_CONFIRMED","EXPANDING" if x.range_atr>=1 else "MODERATE",
      str(frame.index[-1]),reasons)

def rank_opportunity(symbol:str,frame:pd.DataFrame)->dict|None:
    """Lightweight broad-universe ranking; never removes symbols from the scan."""
    if len(frame)<220 or not _valid_market_frame(frame): return None
    d=enrich(frame); x=d.iloc[-1]
    required=["rvol","atr","range_atr","adx","ema9","ema21","macd_hist","bb_width","bb_width_pct"]
    if x[required].isna().any() or x.close<=0: return None
    if x.ema9>x.ema21 and x.macd_hist>0: direction="LONG"
    elif x.ema9<x.ema21 and x.macd_hist<0: direction="SHORT"
    else: return None
    rvol_component=min(1.0,max(0.0,(float(x.rvol)-0.8)/1.7))
    expansion_component=min(1.0,max(0.0,float(x.range_atr)/2.0))
    width_component=min(1.0,max(0.0,float(x.bb_width_pct)))
    trend_component=min(1.0,max(0.0,float(x.adx)/40.0))
    breakout_distance=(x.close-x.donchian_high) if direction=="LONG" else (x.donchian_low-x.close)
    proximity_component=1.0 if breakout_distance>=0 else max(0.0,1.0-abs(float(breakout_distance))/float(x.atr))
    score=round(30*rvol_component+25*expansion_component+15*width_component+
                20*trend_component+10*proximity_component,1)
    return {"symbol":symbol,"direction":direction,"rank_score":score,
            "rvol":round(float(x.rvol),2),"atr_expansion":round(float(x.range_atr),2),
            "adx":round(float(x.adx),1),"timestamp":str(frame.index[-1])}


def diagnose_rejection(symbol:str,frame:pd.DataFrame,min_score=70,min_rvol=1.5,min_rr=1.5,
                       max_extension=1.25)->str:
    """Return the first actionable gate that prevented an accepted signal."""
    if frame is None or len(frame)<220: return "INSUFFICIENT_INDICATOR_WARMUP"
    if not _valid_market_frame(frame): return "INVALID_OR_GAPPED_MARKET_DATA"
    d=enrich(frame); x=d.iloc[-1]; p=d.iloc[-2]
    required=["atr","rvol","ema9","ema21","macd_hist","macd_accel","adx","vwap",
              "donchian_high","donchian_low","range_atr","close_location","bb_width"]
    if x[required].isna().any() or p[["bb_width","squeeze"]].isna().any():
        return "INDICATOR_WARMUP_OR_MISSING_VALUE"
    if x.close<=0 or x.atr<=0 or x.volume<=0: return "INVALID_PRICE_OR_VOLUME"
    direction="LONG" if x.close>x.donchian_high and x.ema9>x.ema21 and x.macd_hist>0 else (
        "SHORT" if x.close<x.donchian_low and x.ema9<x.ema21 and x.macd_hist<0 else "")
    if not direction: return "NO_DIRECTIONAL_DONCHIAN_BREAKOUT"
    sign=1 if direction=="LONG" else -1
    squeeze_release=bool(p.squeeze or x.squeeze or x.bb_width_pct<.25)
    e1a=10 if squeeze_release and x.bb_width>p.bb_width else 5 if x.bb_width>p.bb_width else 0
    e1b=10 if sign*x.macd_accel>0 and sign*x.macd_hist>0 else 5 if sign*x.macd_hist>0 else 0
    e1c=min(10,max(0,10*(float(x.rvol)-1)/max(min_rvol-1,.1)))
    breakout_distance=(x.close-x.donchian_high) if sign>0 else (x.donchian_low-x.close)
    e1d=10 if breakout_distance>=0 and x.range_atr>=1 else 5 if x.range_atr>=.8 else 0
    e1e=5 if (x.close_location>=.7 if sign>0 else x.close_location<=.3) else 0
    prior_low=float(d.low.iloc[-8:-2].min()); prior_high=float(d.high.iloc[-8:-2].max())
    sweep=(float(d.low.iloc[-2])<prior_low and x.close>prior_low) if sign>0 else (
        float(d.high.iloc[-2])>prior_high and x.close<prior_high)
    cvd_ok=sign*float(x.cvd-d.cvd.iloc[-5])>0
    structure_ok=(x.close>p.high and x.close>x.ema9) if sign>0 else (x.close<p.low and x.close<x.ema9)
    displacement=x.range_atr>=1 and (x.close_location>=.65 if sign>0 else x.close_location<=.35)
    e2=(8 if sweep else 0)+(7 if cvd_ok else 0)+(10 if structure_ok else 0)+(5 if displacement else 0)
    e3=(7 if (x.ema9>x.ema21 if sign>0 else x.ema9<x.ema21) else 0)
    e3+=(7 if (x.close>x.vwap if sign>0 else x.close<x.vwap) else 0)
    e3+=(7 if x.adx>=20 and (x.di_plus>x.di_minus if sign>0 else x.di_minus>x.di_plus) else 3 if x.adx>=16 else 0)
    e3+=(4 if (x.close>d.close.iloc[-4] if sign>0 else x.close<d.close.iloc[-4]) else 0)
    score=round((e1a+e1b+e1c+e1d+e1e+e2+e3),1)
    if score<min_score: return "QUALITY_SCORE_BELOW_MINIMUM"
    if x.rvol<min_rvol: return "RELATIVE_VOLUME_BELOW_MINIMUM"
    if not structure_ok: return "STRUCTURE_CONFIRMATION_MISSING"
    if abs(float(x.close-x.ema9))/float(x.atr)>max_extension: return "ENTRY_OVEREXTENDED_FROM_EMA9"
    swing=float(d.low.iloc[-4:].min()) if sign>0 else float(d.high.iloc[-4:].max())
    atr_stop=float(x.close-sign*1.2*x.atr)
    swing_distance=abs(float(x.close-swing))
    stop=swing if sign*(x.close-swing)>0 and .5*x.atr<=swing_distance<=1.8*x.atr else atr_stop
    risk=abs(float(x.close-stop))
    if risk<=0: return "INVALID_STOP_DISTANCE"
    if abs(float(x.close+sign*2.5*risk-float(x.close)))/risk<min_rr:
        return "RISK_REWARD_BELOW_MINIMUM"
    return "UNCLASSIFIED_SIGNAL_REJECTION"

