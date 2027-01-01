from __future__ import annotations
import pandas as pd
from app.engines import evaluate
from app.indicators import enrich

def run_backtest(symbol:str,frame:pd.DataFrame,fee_bps:float=10,slippage_bps:float=5,
                 max_hold_bars:int=48,engines=("momentum","entry","trend"))->dict:
    """Next-bar-open cost-adjusted replay; 5m bars; conservative stop-first intrabar logic."""
    data=enrich(frame); trades=[]; i=220
    while i<len(data)-1:
        decision=evaluate(symbol,data.iloc[:i+1],min_score=70,min_rvol=1.5,min_rr=1.5,engines=engines)
        if decision is None:
            i+=1; continue
        sign=1 if decision.direction=="LONG" else -1
        entry=float(data.iloc[i+1].open)*(1+sign*slippage_bps/10000)
        stop=decision.stop
        if sign*(entry-stop)<=0:
            i+=1; continue
        risk=abs(entry-stop)
        if risk<=0:
            i+=1; continue
        target1=entry+sign*1.0*risk; target2=entry+sign*2.5*risk
        exit_price=None; reason="DATA_END"; exit_i=min(len(data)-1,i+max_hold_bars)
        mfe=0.0; mae=0.0; target1_i=None; partial_booked=False
        for j in range(i+1,exit_i+1):
            bar=data.iloc[j]
            favourable=sign*((bar.high-entry) if sign>0 else (bar.low-entry))
            adverse=-sign*((bar.low-entry) if sign>0 else (bar.high-entry))
            mfe=max(mfe,float(favourable)); mae=max(mae,float(adverse))
            active_stop=entry if partial_booked else stop
            stop_hit=(bar.low<=active_stop) if sign>0 else (bar.high>=active_stop)
            target_hit=(bar.high>=target2) if sign>0 else (bar.low<=target2)
            if stop_hit:
                gap_fill=(min(active_stop,float(bar.open)) if sign>0 else max(active_stop,float(bar.open)))
                exit_price=gap_fill; reason="BREAKEVEN_STOP" if partial_booked else "STOP"; exit_i=j; break
            if target1_i is None and ((bar.high>=target1) if sign>0 else (bar.low<=target1)):
                target1_i=j; partial_booked=True
            if target_hit:
                exit_price=target2; reason="TARGET2"; exit_i=j; break
            if j>i+2 and ((bar.close<bar.ema9) if sign>0 else (bar.close>bar.ema9)):
                exit_price=float(bar.close); reason="TREND_INVALIDATION"; exit_i=j; break
        if exit_price is None: exit_price=float(data.iloc[exit_i].close)
        exit_price*=1-sign*slippage_bps/10000
        if partial_booked:
            partial_exit=target1*(1-sign*slippage_bps/10000)
            gross=.5*sign*(partial_exit-entry)+.5*sign*(exit_price-entry)
            costs=(entry+.5*partial_exit+.5*exit_price)*(fee_bps/10000)
        else:
            gross=sign*(exit_price-entry); costs=(entry+exit_price)*(fee_bps/10000)
        net=gross-costs
        trades.append({"direction":decision.direction,"entry":entry,"exit":exit_price,
          "net_pnl_per_unit":net,"r_multiple":net/risk,"bars_held":exit_i-i,
          "exit_reason":reason,"signal_score":decision.score,"mfe_r":mfe/risk,"mae_r":mae/risk,
          "bars_to_target1":(target1_i-i) if target1_i is not None else None})
        i=exit_i+1
    if not trades:
        return {"trades":[],"count":0,"win_rate":0.0,"profit_factor":0.0,"expectancy_r":0.0,
                "max_drawdown_r":0.0,"false_breakout_rate":0.0,"average_holding_minutes":0.0}
    t=pd.DataFrame(trades); wins=t[t.net_pnl_per_unit>0].net_pnl_per_unit.sum()
    losses=abs(t[t.net_pnl_per_unit<0].net_pnl_per_unit.sum())
    equity=t.r_multiple.cumsum(); dd=equity-equity.cummax()
    longs=t[t.direction=="LONG"]; shorts=t[t.direction=="SHORT"]
    return {"trades":trades,"count":len(t),"win_rate":round(float((t.r_multiple>0).mean()),4),
      "profit_factor":round(float(wins/losses),3) if losses else None,
      "expectancy_r":round(float(t.r_multiple.mean()),4),"max_drawdown_r":round(float(dd.min()),4),
      "false_breakout_rate":round(float((t.exit_reason=="STOP").mean()),4),
      "average_holding_minutes":round(float(t.bars_held.mean()*5),1),
      "average_mfe_r":round(float(t.mfe_r.mean()),3),"average_mae_r":round(float(t.mae_r.mean()),3),
      "average_bars_to_target1":round(float(t.bars_to_target1.dropna().mean()),2) if t.bars_to_target1.notna().any() else None,
      "long_count":len(longs),"long_win_rate":round(float((longs.r_multiple>0).mean()),4) if len(longs) else None,
      "short_count":len(shorts),"short_win_rate":round(float((shorts.r_multiple>0).mean()),4) if len(shorts) else None}

def run_ablation_suite(symbol:str,frame:pd.DataFrame,fee_bps:float=10,slippage_bps:float=5)->dict:
    """A-D engine ablations on identical bars and execution assumptions."""
    variants={"A_momentum_only":("momentum",),
      "B_momentum_plus_entry":("momentum","entry"),
      "C_momentum_plus_trend":("momentum","trend"),
      "D_full_hybrid":("momentum","entry","trend")}
    return {name:run_backtest(symbol,frame,fee_bps,slippage_bps,48,engines)
            for name,engines in variants.items()}
