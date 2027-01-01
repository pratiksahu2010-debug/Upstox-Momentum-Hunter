from __future__ import annotations
import pandas as pd
from app.engines import evaluate
from app.indicators import enrich

def run_backtest(symbol: str, frame: pd.DataFrame, fee_bps: float = 10,
                 slippage_bps: float = 5, max_hold_bars: int = 12,
                 engines=("momentum", "entry", "trend"),
                 max_entry_gap_atr: float = 0.5) -> dict:
    """Five-minute next-open replay with gap rejection and live-style virtual exits."""
    if max_hold_bars < 1 or fee_bps < 0 or slippage_bps < 0 or max_entry_gap_atr < 0:
        raise ValueError("Invalid backtest execution parameters")
    data = enrich(frame)
    trades = []
    rejected_gap_entries = 0
    i = 220
    while i < len(data) - 1:
        decision = evaluate(symbol, data.iloc[:i+1], min_score=70,
                            min_rvol=1.5, min_rr=1.5, engines=engines)
        if decision is None:
            i += 1
            continue
        sign = 1 if decision.direction == "LONG" else -1
        next_bar = data.iloc[i+1]
        raw_entry = float(next_bar.open)
        # Reject overnight/news gaps rather than granting an unrealistic fill.
        gap_atr = abs(raw_entry - decision.entry) / max(decision.atr, 1e-12)
        if gap_atr > max_entry_gap_atr:
            rejected_gap_entries += 1
            i += 1
            continue
        entry = raw_entry * (1 + sign * slippage_bps / 10000)
        stop = float(decision.stop)
        if sign * (entry - stop) <= 0:
            i += 1
            continue
        risk = abs(entry-stop)
        target1, target2 = entry + sign*risk, entry + sign*2.5*risk
        active_stop = stop
        partial_booked = False
        partial_exit = None
        exit_price = None
        reason = "TIME_EXIT"
        exit_i = min(len(data)-1, i+max_hold_bars)
        mfe = mae = 0.0
        target1_i = None
        for j in range(i+1, exit_i+1):
            bar = data.iloc[j]
            high, low, op, close = map(float, (bar.high, bar.low, bar.open, bar.close))
            mfe = max(mfe, sign*((high-entry) if sign > 0 else (low-entry)))
            mae = max(mae, -sign*((low-entry) if sign > 0 else (high-entry)))
            # Stop is checked before targets if both are touched within one OHLC bar.
            stop_hit = low <= active_stop if sign > 0 else high >= active_stop
            if stop_hit:
                exit_price = min(active_stop, op) if sign > 0 else max(active_stop, op)
                reason = "BREAKEVEN_OR_TRAIL_STOP" if partial_booked else "STOP"
                exit_i = j
                break
            hit1 = high >= target1 if sign > 0 else low <= target1
            if hit1 and not partial_booked:
                partial_booked = True
                partial_exit = target1
                target1_i = j
                active_stop = entry
            hit2 = high >= target2 if sign > 0 else low <= target2
            if hit2:
                exit_price = target2
                reason = "TARGET2"
                exit_i = j
                break
            # Match the live manager's EMA9/ATR trail after target 1.
            if partial_booked and pd.notna(bar.ema9) and pd.notna(bar.atr) and bar.atr > 0:
                candidate = float(bar.ema9 - sign*0.8*bar.atr)
                active_stop = max(active_stop, candidate) if sign > 0 else min(active_stop, candidate)
            # Match live trend deterioration exit.
            if (close < float(bar.vwap) and close < float(bar.ema9)) if sign > 0 else (
                    close > float(bar.vwap) and close > float(bar.ema9)):
                exit_price = close
                reason = "MOMENTUM_DETERIORATION"
                exit_i = j
                break
        if exit_price is None:
            exit_price = float(data.iloc[exit_i].close)
        exit_price *= 1 - sign*slippage_bps/10000
        if partial_booked:
            partial_fill = partial_exit * (1-sign*slippage_bps/10000)
            gross = .5*sign*(partial_fill-entry) + .5*sign*(exit_price-entry)
            costs = (entry + .5*partial_fill + .5*exit_price) * fee_bps/10000
        else:
            gross = sign*(exit_price-entry)
            costs = (entry+exit_price)*fee_bps/10000
        net = gross-costs
        trades.append({"direction":decision.direction, "entry":entry, "signal_close":decision.entry,
            "entry_gap_atr":round(gap_atr,3), "exit":exit_price, "net_pnl_per_unit":net,
            "r_multiple":net/risk, "bars_held":exit_i-i, "exit_reason":reason,
            "signal_score":decision.score, "mfe_r":mfe/risk, "mae_r":mae/risk,
            "partial_50pct":partial_booked,
            "bars_to_target1":(target1_i-i) if target1_i is not None else None})
        i = exit_i+1
    if not trades:
        return {"trades":[], "count":0, "win_rate":0.0, "profit_factor":0.0,
                "expectancy_r":0.0, "max_drawdown_r":0.0, "false_breakout_rate":0.0,
                "average_holding_minutes":0.0, "rejected_gap_entries":rejected_gap_entries}
    t = pd.DataFrame(trades)
    wins = t.loc[t.net_pnl_per_unit > 0, "net_pnl_per_unit"].sum()
    losses = abs(t.loc[t.net_pnl_per_unit < 0, "net_pnl_per_unit"].sum())
    equity = t.r_multiple.cumsum()
    dd = equity-equity.cummax()
    longs, shorts = t[t.direction=="LONG"], t[t.direction=="SHORT"]
    return {"trades":trades, "count":len(t),
        "win_rate":round(float((t.r_multiple>0).mean()),4),
        "profit_factor":round(float(wins/losses),3) if losses else None,
        "expectancy_r":round(float(t.r_multiple.mean()),4),
        "max_drawdown_r":round(float(dd.min()),4),
        "false_breakout_rate":round(float((t.exit_reason=="STOP").mean()),4),
        "rejected_gap_entries":rejected_gap_entries,
        "average_holding_minutes":round(float(t.bars_held.mean()*5),1),
        "average_mfe_r":round(float(t.mfe_r.mean()),3),
        "average_mae_r":round(float(t.mae_r.mean()),3),
        "average_bars_to_target1":round(float(t.bars_to_target1.dropna().mean()),2)
            if t.bars_to_target1.notna().any() else None,
        "long_count":len(longs),
        "long_win_rate":round(float((longs.r_multiple>0).mean()),4) if len(longs) else None,
        "short_count":len(shorts),
        "short_win_rate":round(float((shorts.r_multiple>0).mean()),4) if len(shorts) else None}

def run_ablation_suite(symbol: str, frame: pd.DataFrame, fee_bps: float = 10,
                       slippage_bps: float = 5, max_hold_bars: int = 12) -> dict:
    variants = {"A_momentum_only":("momentum",),
        "B_momentum_plus_entry":("momentum","entry"),
        "C_momentum_plus_trend":("momentum","trend"),
        "D_full_hybrid":("momentum","entry","trend")}
    return {name:run_backtest(symbol, frame, fee_bps, slippage_bps,
                              max_hold_bars, engines) for name, engines in variants.items()}
