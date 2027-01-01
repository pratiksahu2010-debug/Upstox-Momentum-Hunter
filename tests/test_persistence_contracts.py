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
