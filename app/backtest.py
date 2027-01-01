from __future__ import annotations
import pandas as pd
from app.engines import evaluate
from app.indicators import enrich

def run_backtest(symbol:str,frame:pd.DataFrame,fee_bps:float=10,slippage_bps:float=5,
                 max_hold_bars:int=48,engines=("momentum","entry","trend"))->dict:
    """Next-bar-open cost-adjusted replay; 5m bars; no signal-time lookahead."""
    data=enrich(frame); trades=[]; i=220
    while i<len(data)-1:
        decision=evaluate(symbol,data.iloc[:i+1],min_score=70,min_rvol=1.5,min_rr=1.5,engines=engines)
        if decision is None: i+=1; continue
        sign=1 if decision.direction=="LONG" else -1
        entry=float(data.iloc[i+1].open)*(1+sign*slippage_bps/10000)
        stop=decision.stop; risk=abs(entry-stop)
        if risk<=0: i+=1; continue
        exit_price=None; reason="DATA_END"; exit_i=min(len(data)-1,i+max_hold_bars)
        for j in range(i+1,exit_i+1):
            bar=data.iloc[j]
            stop_hit=(bar.low<=stop) if sign>0 else (bar.high>=stop)
            target_hit=(bar.high>=decision.target2) if sign>0 else (bar.low<=decision.target2)
            if stop_hit:
                exit_price=stop; reason="STOP"; exit_i=j; break
            if target_hit:
                exit_price=decision.target2; reason="TARGET2"; exit_i=j; break
            if j>i+2 and ((bar.close<bar.ema9) if sign>0 else (bar.close>bar.ema9)):
                exit_price=float(bar.close); reason="TREND_INVALIDATION"; exit_i=j; break
        if exit_price is None: exit_price=float(data.iloc[exit_i].close)
        exit_price*=1-sign*slippage_bps/10000
        gross=sign*(exit_price-entry); costs=(entry+exit_price)*(fee_bps/10000)
        net=gross-costs
        trades.append({"direction":decision.direction,"entry":entry,"exit":exit_price,
          "net_pnl_per_unit":net,"r_multiple":net/risk,"bars_held":exit_i-i,
          "exit_reason":reason,"signal_score":decision.score})
        i=exit_i+1
    if not trades:
        return {"trades":[],"count":0,"win_rate":0.0,"profit_factor":0.0,"expectancy_r":0.0,"max_drawdown_r":0.0}
    t=pd.DataFrame(trades); wins=t[t.net_pnl_per_unit>0].net_pnl_per_unit.sum()
    losses=abs(t[t.net_pnl_per_unit<0].net_pnl_per_unit.sum())
    equity=t.r_multiple.cumsum(); dd=equity-equity.cummax()
    return {"trades":trades,"count":len(t),"win_rate":round(float((t.r_multiple>0).mean()),4),
      "profit_factor":round(float(wins/losses),3) if losses else None,
      "expectancy_r":round(float(t.r_multiple.mean()),4),"max_drawdown_r":round(float(dd.min()),4),
      "average_holding_minutes":round(float(t.bars_held.mean()*5),1)}

def run_ablation_suite(symbol:str,frame:pd.DataFrame,fee_bps:float=10,slippage_bps:float=5)->dict:
    """Comparable A-D engine ablations over identical bars and execution assumptions."""
    variants={
      "A_momentum_only":("momentum",),
      "B_momentum_plus_entry":("momentum","entry"),
      "C_momentum_plus_trend":("momentum","trend"),
      "D_full_hybrid":("momentum","entry","trend"),
    }
    return {name:run_backtest(symbol,frame,fee_bps,slippage_bps,48,engines)
            for name,engines in variants.items()}
