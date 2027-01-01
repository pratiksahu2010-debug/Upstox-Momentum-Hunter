CREATE TABLE IF NOT EXISTS signals (
  id BIGSERIAL PRIMARY KEY,
  symbol TEXT NOT NULL,
  direction TEXT NOT NULL CHECK (direction IN ('LONG','SHORT')),
  candle_ts TIMESTAMPTZ NOT NULL,
  score DOUBLE PRECISION NOT NULL CHECK (score >= 0 AND score <= 100),
  payload JSONB NOT NULL,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  UNIQUE(symbol,direction,candle_ts)
);
CREATE INDEX IF NOT EXISTS ix_signals_created_at ON signals(created_at DESC);
CREATE TABLE IF NOT EXISTS feed_events (
  id BIGSERIAL PRIMARY KEY,
  event_type TEXT NOT NULL,
  payload JSONB NOT NULL,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
