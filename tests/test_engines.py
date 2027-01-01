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


def test_candle_builder_drops_same_session_gap_without_publishing_partial_bar():
    from datetime import datetime
    from zoneinfo import ZoneInfo
    b=CandleBuilder(); z=ZoneInfo("Asia/Kolkata")
    b.on_tick("GAP",100,100,datetime(2026,1,1,9,15,tzinfo=z))
    closed=b.on_tick("GAP",103,130,datetime(2026,1,1,9,17,tzinfo=z))
    assert not any(minutes==1 for minutes,_ in closed)
    assert b.frame("GAP",1).empty
    assert b.gaps["GAP"] >= 1

def test_cumulative_volume_reset_does_not_create_negative_volume():
    from datetime import datetime
    from zoneinfo import ZoneInfo
    b=CandleBuilder(); z=ZoneInfo("Asia/Kolkata")
    b.on_tick("RESET",100,1000,datetime(2026,1,1,9,15,tzinfo=z))
    b.on_tick("RESET",101,20,datetime(2026,1,1,9,15,10,tzinfo=z))
    assert b.current[("RESET",1)].volume == 0
    assert b.current[("RESET",1)].delta_volume == 0

def test_trade_manager_supersedes_opposite_direction_and_restores():
    from types import SimpleNamespace
    from app.trade_manager import TradeManager
    manager=TradeManager()
    long=SimpleNamespace(symbol="ABC",direction="LONG",entry=100,stop=98,
        target1=102,target2=105,timestamp="2026-01-01T09:20:00+05:30")
    short=SimpleNamespace(symbol="ABC",direction="SHORT",entry=99,stop=101,
        target1=97,target2=94,timestamp="2026-01-01T09:25:00+05:30")
    assert manager.register(long) == []
    events=manager.register(short)
    assert len(events)==1 and events[0][1]=="OPPOSITE_SIGNAL_SUPERSEDED"
    assert list(manager.active)==[("ABC","SHORT")]
    snapshot=manager.snapshot()
    restored=TradeManager(); restored.restore(snapshot)
    assert list(restored.active)==[("ABC","SHORT")]
    assert restored.active[("ABC","SHORT")].entry==99

def test_backtest_default_holding_period_matches_intraday_window():
    import inspect
    from app.backtest import run_backtest
    assert inspect.signature(run_backtest).parameters["max_hold_bars"].default == 12


def test_evaluator_rejects_intraday_data_holes():
    idx=pd.date_range("2026-01-01 09:15",periods=250,freq="5min",tz="Asia/Kolkata")
    idx=idx.delete(120)
    close=pd.Series(range(100,349),index=idx,dtype=float)
    d=pd.DataFrame({"open":close-.2,"high":close+1,"low":close-1,"close":close,
                    "volume":1000.,"delta_volume":0.},index=idx)
    assert evaluate("GAP",d) is None

def test_trade_manager_assumes_stop_before_target_on_ambiguous_bar():
    from types import SimpleNamespace
    from datetime import datetime
    from zoneinfo import ZoneInfo
    from app.trade_manager import TradeManager
    from app.candles import Candle
    idx=pd.date_range("2026-01-01 09:15",periods=30,freq="1min",tz="Asia/Kolkata")
    close=pd.Series([100+i*.01 for i in range(30)],index=idx)
    frame=pd.DataFrame({"open":close,"high":close+1,"low":close-1,"close":close,
                        "volume":1000.,"delta_volume":0.},index=idx)
    manager=TradeManager()
    signal=SimpleNamespace(symbol="ABC",direction="LONG",entry=100,stop=99,
        target1=102,target2=105,timestamp="2026-01-01T09:20:00+05:30")
    manager.register(signal)
    candle=Candle(datetime(2026,1,1,9,45,tzinfo=ZoneInfo("Asia/Kolkata")),
                  100,106,98,104,100,5,0)
    events=manager.on_bar("ABC",candle,frame)
    assert len(events)==1 and events[0][1]=="STOP_INVALIDATED"
    assert not manager.active
