import pandas as pd
from app.candles import CandleBuilder
from app.indicators import enrich
from app.engines import evaluate,rank_opportunity
from app.backtest import run_backtest,run_ablation_suite

def test_candle_builder_closes_one_minute():
    from datetime import datetime
    from zoneinfo import ZoneInfo
    b=CandleBuilder(); z=ZoneInfo("Asia/Kolkata")
    b.on_tick("ABC",100,100,datetime(2026,1,1,9,15,tzinfo=z))
    closed=b.on_tick("ABC",101,110,datetime(2026,1,1,9,16,tzinfo=z))
    assert any(minutes==1 for minutes,_ in closed)

def test_indicators_are_finite_after_warmup():
    idx=pd.date_range("2026-01-01",periods=250,freq="5min",tz="Asia/Kolkata")
    close=pd.Series(range(100,350),index=idx,dtype=float)
    d=pd.DataFrame({"open":close-.2,"high":close+1,"low":close-1,"close":close,
                    "volume":1000.0,"delta_volume":100.0},index=idx)
    x=enrich(d)
    for col in ("ema9","ema21","atr","macd_hist","adx","rvol","vwap","donchian_high"):
        assert col in x and pd.notna(x.iloc[-1][col])
    assert x.iloc[-1].ema9>x.iloc[-1].ema21

def test_evaluator_does_not_signal_before_warmup():
    idx=pd.date_range("2026-01-01",periods=100,freq="5min",tz="Asia/Kolkata")
    d=pd.DataFrame({"open":100.,"high":101.,"low":99.,"close":100.,"volume":1000.,
                    "delta_volume":0.},index=idx)
    assert evaluate("ABC",d) is None

def test_backtest_returns_metrics_shape():
    idx=pd.date_range("2026-01-01",periods=250,freq="5min",tz="Asia/Kolkata")
    c=pd.Series([100+i*.05 for i in range(250)],index=idx)
    d=pd.DataFrame({"open":c,"high":c+0.2,"low":c-0.2,"close":c,
                    "volume":1000.,"delta_volume":0.},index=idx)
    ranked=rank_opportunity("ABC",d)
    assert ranked is not None and ranked["symbol"]=="ABC"
    result=run_backtest("ABC",d)
    assert "count" in result and "expectancy_r" in result
    suite=run_ablation_suite("ABC",d)
    assert set(suite)=={"A_momentum_only","B_momentum_plus_entry","C_momentum_plus_trend","D_full_hybrid"}
