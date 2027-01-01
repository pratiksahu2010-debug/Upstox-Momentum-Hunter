CREATE TABLE IF NOT EXISTS candles (
  id BIGSERIAL PRIMARY KEY,
  symbol TEXT NOT NULL,
  timeframe SMALLINT NOT NULL CHECK (timeframe IN (1,5)),
  candle_ts TIMESTAMPTZ NOT NULL,
  open DOUBLE PRECISION NOT NULL,
  high DOUBLE PRECISION NOT NULL,
  low DOUBLE PRECISION NOT NULL,
  close DOUBLE PRECISION NOT NULL,
  volume DOUBLE PRECISION NOT NULL,
  delta_volume DOUBLE PRECISION NOT NULL,
  tick_count INTEGER NOT NULL,
  UNIQUE(symbol,timeframe,candle_ts)
);
CREATE INDEX IF NOT EXISTS ix_candles_symbol_time
  ON candles(symbol,timeframe,candle_ts DESC);
