import httpx
from app.config import settings

async def send_telegram(text: str) -> bool:
    if not settings.telegram_bot_token or not settings.telegram_chat_id: return False
    url=f"https://api.telegram.org/bot{settings.telegram_bot_token}/sendMessage"
    payload={"chat_id":settings.telegram_chat_id,"text":text,"disable_web_page_preview":True}
    async with httpx.AsyncClient(timeout=10) as client:
        r=await client.post(url,json=payload)
        r.raise_for_status()
    return True

def format_signal(s) -> str:
    chart=f"https://www.tradingview.com/chart/?symbol=NSE%3A{s.symbol}"
    return (f"🚀 MOMENTUM EXPLOSION — {s.direction}\n\n"
      f"Symbol: {s.symbol}\nUnderlying Price: {s.entry:.2f}\nSignal Time (IST): {s.timestamp}\n"
      f"Signal Score: {s.score}/100\nSetup: {s.setup}\nEntry Zone: {s.entry:.2f}\n"
      f"Stop Loss: {s.stop:.2f}\nTarget 1: {s.target1:.2f}\nTarget 2: {s.target2:.2f}\n"
      f"Risk/Reward: 1:{s.rr:.2f}\n\nMOMENTUM\nEMA 9/21: {s.ema9:.2f}/{s.ema21:.2f}\n"
      f"VWAP: {s.vwap:.2f}\nADX: {s.adx:.1f}\nMACD Histogram: {s.macd_hist:.4f}\n"
      f"Relative Volume: {s.rvol:.2f}x\nATR: {s.atr:.2f}\n\n"
      f"MARKET STRUCTURE\nLiquidity: {s.liquidity}\nCVD: {s.cvd}\nStructure: {s.structure}\n"
      f"Momentum: {s.momentum}\n\nExpected holding: 30–60 minutes; actual exit depends on conditions.\n"
      f"Chart: {chart}\n\nSignal-only research alert. No order was placed. CVD is an estimate, not exchange aggressor data.")
