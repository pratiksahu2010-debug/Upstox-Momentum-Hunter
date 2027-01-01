from __future__ import annotations
from collections import defaultdict, deque
from dataclasses import dataclass
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo
import pandas as pd

IST = ZoneInfo("Asia/Kolkata")

@dataclass
class Candle:
    start: datetime
    open: float
    high: float
    low: float
    close: float
    volume: float = 0.0
    ticks: int = 0
    delta_volume: float = 0.0

class CandleBuilder:
    """Builds tick candles; never publishes a candle spanning a same-session data gap."""
    def __init__(self, max_rows: int = 500):
        self.max_rows = max_rows
        self.current = {}
        self.history = defaultdict(lambda: deque(maxlen=max_rows))
        self.last_price = {}
        self.last_cum_volume = {}
        self.gaps = defaultdict(int)
        self.last_tick = {}

    def seed(self, symbol: str, minutes: int, rows: list):
        key = (symbol, minutes)
        parsed = []
        for row in sorted(rows, key=lambda r: r[0]):
            ts = pd.Timestamp(row[0]).to_pydatetime()
            if ts.tzinfo is None:
                ts = ts.replace(tzinfo=IST)
            ts = ts.astimezone(IST).replace(second=0, microsecond=0)
            if ts + timedelta(minutes=minutes) > datetime.now(IST):
                continue
            parsed.append(Candle(ts, float(row[1]), float(row[2]), float(row[3]),
                                 float(row[4]), float(row[5] or 0), 0, 0.0))
        # Deduplicate and retain ordered bars. A same-day hole invalidates the tail
        # after that hole rather than allowing indicators to bridge missing data.
        unique = {c.start: c for c in parsed}
        ordered = [unique[k] for k in sorted(unique)]
        tail = []
        for candle in ordered:
            if tail:
                prev = tail[-1]
                if candle.start.date() == prev.start.date():
                    delta = (candle.start - prev.start).total_seconds()
                    if delta < minutes * 60:
                        continue
                    if delta > minutes * 60 and delta < 6 * 60 * 60:
                        tail = []
            tail.append(candle)
        self.history[key] = deque(tail[-self.max_rows:], maxlen=self.max_rows)

    def on_tick(self, symbol: str, price: float, cumulative_volume: float | None, ts: datetime):
        if price <= 0 or not pd.notna(price):
            return []
        ts = ts.astimezone(IST)
        signed_volume = 0.0
        if cumulative_volume is not None and pd.notna(cumulative_volume):
            old = self.last_cum_volume.get(symbol)
            if old is not None and cumulative_volume >= old:
                dv = cumulative_volume - old
                prev = self.last_price.get(symbol, price)
                signed_volume = dv if price > prev else -dv if price < prev else 0.0
            # A cumulative-volume reset is a new baseline, not negative/huge volume.
            self.last_cum_volume[symbol] = cumulative_volume
        self.last_price[symbol] = price
        self.last_tick[symbol] = ts
        closed = []
        for minutes in (1, 5):
            start = ts.replace(second=0, microsecond=0)
            start = start.replace(minute=(start.minute // minutes) * minutes)
            key = (symbol, minutes)
            cur = self.current.get(key)
            if cur is None:
                self.current[key] = Candle(start, price, price, price, price,
                                           abs(signed_volume), 1, signed_volume)
                continue
            if start < cur.start:
                continue
            if start != cur.start:
                delta = (start - cur.start).total_seconds()
                same_session = start.date() == cur.start.date()
                if same_session and delta == minutes * 60:
                    self.history[key].append(cur)
                    closed.append((minutes, cur))
                elif same_session and delta > minutes * 60:
                    self.gaps[symbol] += 1
                    self.history[key].clear()
                # Overnight/session transition: don't publish the last partial bar.
                self.current[key] = Candle(start, price, price, price, price,
                                           abs(signed_volume), 1, signed_volume)
                continue
            cur.high = max(cur.high, price)
            cur.low = min(cur.low, price)
            cur.close = price
            cur.ticks += 1
            cur.volume += abs(signed_volume)
            cur.delta_volume += signed_volume
        return closed

    def frame(self, symbol, minutes=5):
        rows = list(self.history[(symbol, minutes)])
        if not rows:
            return pd.DataFrame()
        return pd.DataFrame([{"open": x.open, "high": x.high, "low": x.low,
             "close": x.close, "volume": x.volume, "ticks": x.ticks,
             "delta_volume": x.delta_volume} for x in rows],
             index=pd.DatetimeIndex([x.start for x in rows], name="timestamp"))

    def snapshot(self):
        return {"symbols_with_history": len({k[0] for k in self.history if self.history[k]}),
                "active_builders": len(self.current), "gap_count": dict(self.gaps),
                "last_tick_by_symbol": {k: v.isoformat() for k, v in self.last_tick.items()}}
