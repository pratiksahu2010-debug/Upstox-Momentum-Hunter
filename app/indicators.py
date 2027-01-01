from __future__ import annotations
import numpy as np
import pandas as pd

def enrich(frame: pd.DataFrame) -> pd.DataFrame:
    d = frame.copy()
    c, h, l, v = d.close, d.high, d.low, d.volume
    d["ema9"] = c.ewm(span=9, adjust=False).mean()
    d["ema21"] = c.ewm(span=21, adjust=False).mean()
    d["ema20"] = c.ewm(span=20, adjust=False).mean()
    d["ema50"] = c.ewm(span=50, adjust=False).mean()
    d["ema200"] = c.ewm(span=200, adjust=False).mean()
    mid = c.rolling(20).mean()
    sd = c.rolling(20).std(ddof=0)
    d["bb_upper"], d["bb_lower"] = mid + 2*sd, mid - 2*sd
    d["bb_width"] = (d.bb_upper-d.bb_lower) / mid.replace(0, np.nan)
    d["bb_width_pct"] = d.bb_width.rolling(120, min_periods=30).rank(pct=True)
    d["atr"] = _atr(d, 14)
    d["kc_mid"] = d.ema20
    d["kc_upper"], d["kc_lower"] = d.kc_mid + 1.5*d.atr, d.kc_mid - 1.5*d.atr
    d["squeeze"] = (d.bb_upper < d.kc_upper) & (d.bb_lower > d.kc_lower)
    fast, slow = c.ewm(span=12, adjust=False).mean(), c.ewm(span=26, adjust=False).mean()
    d["macd"] = fast-slow
    d["macd_signal"] = d.macd.ewm(span=9, adjust=False).mean()
    d["macd_hist"] = d.macd-d.macd_signal
    d["macd_accel"] = d.macd_hist.diff()
    prev = c.shift()
    tr = pd.concat([(h-l), (h-prev).abs(), (l-prev).abs()], axis=1).max(axis=1)
    up, down = h.diff(), -l.diff()
    plus_dm = up.where((up > down) & (up > 0), 0.0)
    minus_dm = down.where((down > up) & (down > 0), 0.0)
    atr = tr.ewm(alpha=1/14, adjust=False).mean()
    pdi = 100*plus_dm.ewm(alpha=1/14, adjust=False).mean()/atr.replace(0,np.nan)
    mdi = 100*minus_dm.ewm(alpha=1/14, adjust=False).mean()/atr.replace(0,np.nan)
    dx = 100*(pdi-mdi).abs()/(pdi+mdi).replace(0,np.nan)
    d["adx"] = dx.ewm(alpha=1/14, adjust=False).mean()
    d["di_plus"], d["di_minus"] = pdi, mdi
    d["rvol"] = v / v.rolling(20).mean().replace(0,np.nan)
    d["range_atr"] = (h-l)/d.atr.replace(0,np.nan)
    d["donchian_high"] = h.shift(1).rolling(10).max()
    d["donchian_low"] = l.shift(1).rolling(10).min()
    d["close_location"] = (c-l)/(h-l).replace(0,np.nan)
    d["vwap"] = _session_vwap(d)
    d["cvd"] = d.get("delta_volume", pd.Series(0,index=d.index)).cumsum()
    return d.replace([np.inf,-np.inf], np.nan)

def _atr(d: pd.DataFrame, n: int) -> pd.Series:
    prev=d.close.shift()
    tr=pd.concat([d.high-d.low,(d.high-prev).abs(),(d.low-prev).abs()],axis=1).max(axis=1)
    return tr.ewm(alpha=1/n,adjust=False).mean()

def _session_vwap(d: pd.DataFrame) -> pd.Series:
    typical=(d.high+d.low+d.close)/3
    dates=pd.to_datetime(d.index).date
    pv=typical*d.volume
    return pv.groupby(dates).cumsum()/d.volume.groupby(dates).cumsum().replace(0,np.nan)
