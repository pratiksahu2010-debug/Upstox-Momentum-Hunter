import pandas as pd
from app.indicators import enrich
from app.candles import CandleBuilder
from app.engines import evaluate

def test_candle_builder_closes_one_minute():
    b=CandleBuilder()
    from datetime import datetime
    from zoneinfo import ZoneInfo
    z=ZoneInfo("Asia/Kolkata")
    b.on_tick("ABC",100,100,datetime(2026,1,1,9,15,tzinfo=z))
    closed=b.on_tick("ABC",101,110,datetime(2026,1,1,9,16,tzinfo=z))
    assert any(x[0]==1 for x in closed)

def test_indicators_have_expected_columns():
    idx=pd.date_range("2026-01-01",periods=250,freq="5min",tz="Asia/Kolkata")
    close=pd.Series(range(100,350),index=idx,dtype=float)
    d=pd.DataFrame({"open":close-.2,"high":close+1,"low":close-1,"close":close,
                    "volume":1000.0,"delta_volume":100.0},index=idx)
    x=enrich(d)
    for col in ("ema9","ema21","atr","macd_hist","adx","rvol","vwap","donchian_high"):
        assert col in x
    assert x.iloc[-1].ema9 > x.iloc[-1].ema21
