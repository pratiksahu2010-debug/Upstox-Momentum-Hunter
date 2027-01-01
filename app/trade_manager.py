from __future__ import annotations
from dataclasses import dataclass, asdict
from app.indicators import enrich

@dataclass
class PaperTrade:
    symbol: str
    direction: str
    entry: float
    stop: float
    target1: float
    target2: float
    risk: float
    remaining_fraction: float = 1.0
    target1_booked: bool = False
    best_price: float = 0.0
    status: str = "OPEN"
    opened_at: str = ""
    exit_price: float | None = None

    def payload(self):
        return asdict(self)

class TradeManager:
    """Signal lifecycle simulator only; never creates broker orders or positions."""
    def __init__(self):
        self.active = {}

    def register(self, signal):
        events = []
        # One directional virtual lifecycle per symbol. Opposite signals explicitly
        # supersede the prior reference lifecycle instead of running contradictory ones.
        for key, old in list(self.active.items()):
            if old.symbol == signal.symbol and old.direction != signal.direction:
                old.status = "SUPERSEDED"
                old.exit_price = float(old.stop)
                events.append((old, "OPPOSITE_SIGNAL_SUPERSEDED"))
                del self.active[key]
        key = (signal.symbol, signal.direction)
        if key in self.active:
            previous = self.active.pop(key)
            previous.status = "SUPERSEDED"
            previous.exit_price = float(previous.stop)
            events.append((previous, "SAME_DIRECTION_REPLACED"))
        if key not in self.active:
            self.active[key] = PaperTrade(
                signal.symbol, signal.direction, signal.entry, signal.stop,
                signal.target1, signal.target2, abs(signal.entry-signal.stop),
                1.0, False, signal.entry, "OPEN", signal.timestamp)
        return events

    def restore(self, rows):
        self.active.clear()
        for row in rows:
            trade = PaperTrade(**row)
            if trade.status == "OPEN":
                self.active[(trade.symbol, trade.direction)] = trade

    def snapshot(self):
        return [trade.payload() for trade in self.active.values()]

    def on_bar(self, symbol, candle, frame):
        events = []
        if frame is None or len(frame) < 25:
            return events
        d = enrich(frame)
        x = d.iloc[-1]
        if x[["atr", "ema9", "vwap"]].isna().any():
            return events
        for key, trade in list(self.active.items()):
            if trade.symbol != symbol or trade.status != "OPEN":
                continue
            long = trade.direction == "LONG"
            # Conservative ordering: stop before target if both are touched.
            stopped = candle.low <= trade.stop if long else candle.high >= trade.stop
            if stopped:
                trade.status = "STOPPED"
                trade.exit_price = float(trade.stop)
                events.append((PaperTrade(**trade.payload()), "STOP_INVALIDATED"))
                del self.active[key]
                continue
            reached1 = candle.high >= trade.target1 if long else candle.low <= trade.target1
            if reached1 and not trade.target1_booked:
                trade.target1_booked = True
                trade.remaining_fraction = 0.5
                trade.exit_price = float(trade.target1)
                trade.stop = trade.entry
                events.append((PaperTrade(**trade.payload()), "TARGET1_PARTIAL_50_BREAKEVEN"))
            trade.best_price = max(trade.best_price, candle.high) if long else min(trade.best_price, candle.low)
            if trade.target1_booked and x.atr > 0:
                candidate = float(x.ema9 - (1 if long else -1) * 0.8 * x.atr)
                updated = max(trade.stop, candidate) if long else min(trade.stop, candidate)
                if (long and updated > trade.stop) or (not long and updated < trade.stop):
                    trade.stop = updated
                    events.append((PaperTrade(**trade.payload()), "TRAILING_STOP_UPDATED"))
            reached2 = candle.high >= trade.target2 if long else candle.low <= trade.target2
            if reached2:
                trade.status = "TARGET2"
                trade.exit_price = float(trade.target2)
                events.append((PaperTrade(**trade.payload()), "TARGET2_REACHED"))
                del self.active[key]
                continue
            failed = (candle.close < x.vwap and candle.close < x.ema9) if long else (
                candle.close > x.vwap and candle.close > x.ema9)
            if failed:
                trade.status = "MOMENTUM_EXIT"
                trade.exit_price = float(candle.close)
                events.append((PaperTrade(**trade.payload()), "MOMENTUM_DETERIORATION_EXIT"))
                del self.active[key]
        return events
