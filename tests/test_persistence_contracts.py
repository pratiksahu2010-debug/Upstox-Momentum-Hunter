from pathlib import Path

import pandas as pd

from app.engines import diagnose_rejection
from app.trade_manager import TradeManager


def test_diagnostic_reports_insufficient_warmup():
    frame = pd.DataFrame(columns=["open", "high", "low", "close", "volume"])
    assert diagnose_rejection("ABC", frame) == "INSUFFICIENT_INDICATOR_WARMUP"


def test_new_same_direction_signal_closes_previous_virtual_lifecycle():
    from types import SimpleNamespace

    manager = TradeManager()
    first = SimpleNamespace(symbol="ABC", direction="LONG", entry=100, stop=98,
        target1=102, target2=105, timestamp="2026-01-01T09:20:00+05:30")
    second = SimpleNamespace(symbol="ABC", direction="LONG", entry=101, stop=99,
        target1=103, target2=106, timestamp="2026-01-01T09:25:00+05:30")
    assert manager.register(first) == []
    events = manager.register(second)
    assert len(events) == 1
    assert events[0][1] == "SAME_DIRECTION_REPLACED"
    assert events[0][0].status == "SUPERSEDED"
    assert manager.active[("ABC", "LONG")].entry == 101


def test_neon_migration_contains_all_history_domains():
    sql = Path("migrations/006_neon_analytics.sql").read_text(encoding="utf-8")
    for table in ("trades", "trade_events", "symbol_evaluations", "symbol_status",
                  "health_events", "bot_runs", "daily_stats"):
        assert f"CREATE TABLE IF NOT EXISTS {table}" in sql
    assert "UNIQUE(symbol,candle_ts)" in sql
    assert "REFERENCES signals(id)" in sql


def test_telegram_migration_exposes_uncertain_and_failed_states():
    sql = Path("migrations/007_telegram_delivery_states.sql").read_text(encoding="utf-8")
    assert "'uncertain'" in sql
    assert "'failed'" in sql

def test_reference_performance_migration_is_explicitly_non_broker_pnl():
    sql = Path("migrations/008_reference_performance_metrics.sql").read_text(encoding="utf-8")
    assert "realized_r" in sql
    assert "calls_wins" in sql and "puts_wins" in sql

def test_partial_and_final_exit_events_keep_distinct_reference_prices():
    from types import SimpleNamespace
    from datetime import datetime
    from zoneinfo import ZoneInfo
    from app.candles import Candle

    idx = pd.date_range("2026-01-01 09:15", periods=30, freq="1min", tz="Asia/Kolkata")
    close = pd.Series([100 + i * 0.01 for i in range(30)], index=idx)
    frame = pd.DataFrame({"open": close, "high": close + 0.2, "low": close - 0.2,
                          "close": close, "volume": 1000.0, "delta_volume": 0.0}, index=idx)
    manager = TradeManager()
    signal = SimpleNamespace(symbol="ABC", direction="LONG", entry=100, stop=98,
        target1=102, target2=105, timestamp="2026-01-01T09:20:00+05:30")
    manager.register(signal)
    candle = Candle(datetime(2026, 1, 1, 9, 45, tzinfo=ZoneInfo("Asia/Kolkata")),
                    100, 106, 99, 104, 100, 5, 0)
    events = manager.on_bar("ABC", candle, frame)
    by_name = {name: trade for trade, name in events}
    assert by_name["TARGET1_PARTIAL_50_BREAKEVEN"].exit_price == 102
    assert by_name["TARGET2_REACHED"].exit_price == 105
