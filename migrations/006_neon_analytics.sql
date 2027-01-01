-- Durable analytics and operational history. No raw WebSocket ticks are stored.
CREATE TABLE IF NOT EXISTS trades (
  id BIGSERIAL PRIMARY KEY,
  signal_id BIGINT NOT NULL UNIQUE REFERENCES signals(id) ON DELETE RESTRICT,
  symbol TEXT NOT NULL,
  direction TEXT NOT NULL CHECK (direction IN ('LONG','SHORT')),
  entry_price DOUBLE PRECISION NOT NULL CHECK (entry_price > 0),
  original_stop DOUBLE PRECISION NOT NULL CHECK (original_stop > 0),
  current_stop DOUBLE PRECISION NOT NULL CHECK (current_stop > 0),
  exit_price DOUBLE PRECISION,
  exit_reason TEXT,
  status TEXT NOT NULL DEFAULT 'OPEN',
  opened_at TIMESTAMPTZ NOT NULL,
  closed_at TIMESTAMPTZ,
  quality_score DOUBLE PRECISION,
  adx DOUBLE PRECISION,
  relative_volume DOUBLE PRECISION,
  market_regime TEXT,
  entry_metrics JSONB NOT NULL DEFAULT '{}'::jsonb,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS ix_trades_symbol_opened ON trades(symbol,opened_at DESC);
CREATE INDEX IF NOT EXISTS ix_trades_status ON trades(status,opened_at DESC);

CREATE TABLE IF NOT EXISTS trade_events (
  id BIGSERIAL PRIMARY KEY,
  trade_id BIGINT NOT NULL REFERENCES trades(id) ON DELETE RESTRICT,
  event_type TEXT NOT NULL,
  event_ts TIMESTAMPTZ NOT NULL DEFAULT now(),
  reference_price DOUBLE PRECISION,
  stop_price DOUBLE PRECISION,
  remaining_fraction DOUBLE PRECISION,
  payload JSONB NOT NULL DEFAULT '{}'::jsonb,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS ix_trade_events_trade_ts ON trade_events(trade_id,event_ts,id);

CREATE TABLE IF NOT EXISTS symbol_evaluations (
  id BIGSERIAL PRIMARY KEY,
  symbol TEXT NOT NULL,
  candle_ts TIMESTAMPTZ NOT NULL,
  accepted BOOLEAN NOT NULL DEFAULT false,
  direction TEXT,
  quality_score DOUBLE PRECISION,
  rejection_reason TEXT,
  adx DOUBLE PRECISION,
  relative_volume DOUBLE PRECISION,
  atr DOUBLE PRECISION,
  close_price DOUBLE PRECISION,
  vwap DOUBLE PRECISION,
  ema9 DOUBLE PRECISION,
  ema21 DOUBLE PRECISION,
  macd_hist DOUBLE PRECISION,
  market_regime TEXT,
  metrics JSONB NOT NULL DEFAULT '{}'::jsonb,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  UNIQUE(symbol,candle_ts)
);
CREATE INDEX IF NOT EXISTS ix_symbol_evaluations_candle ON symbol_evaluations(candle_ts DESC);
CREATE INDEX IF NOT EXISTS ix_symbol_evaluations_symbol_ts ON symbol_evaluations(symbol,candle_ts DESC);

CREATE TABLE IF NOT EXISTS symbol_status (
  symbol TEXT PRIMARY KEY,
  instrument_key TEXT,
  active BOOLEAN NOT NULL DEFAULT true,
  last_evaluated_at TIMESTAMPTZ,
  last_candle_at TIMESTAMPTZ,
  last_price DOUBLE PRECISION,
  last_signal_direction TEXT,
  last_quality_score DOUBLE PRECISION,
  last_rejection_reason TEXT,
  feed_status TEXT NOT NULL DEFAULT 'unknown',
  status_payload JSONB NOT NULL DEFAULT '{}'::jsonb,
  updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS health_events (
  id BIGSERIAL PRIMARY KEY,
  severity TEXT NOT NULL DEFAULT 'INFO',
  component TEXT NOT NULL,
  event_type TEXT NOT NULL,
  message TEXT NOT NULL,
  symbol TEXT,
  payload JSONB NOT NULL DEFAULT '{}'::jsonb,
  occurred_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS ix_health_events_occurred ON health_events(occurred_at DESC);
CREATE INDEX IF NOT EXISTS ix_health_events_component ON health_events(component,occurred_at DESC);

CREATE TABLE IF NOT EXISTS bot_runs (
  id BIGSERIAL PRIMARY KEY,
  instance_id TEXT NOT NULL,
  started_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  stopped_at TIMESTAMPTZ,
  status TEXT NOT NULL DEFAULT 'RUNNING',
  stop_reason TEXT,
  startup_payload JSONB NOT NULL DEFAULT '{}'::jsonb,
  shutdown_payload JSONB NOT NULL DEFAULT '{}'::jsonb
);
CREATE INDEX IF NOT EXISTS ix_bot_runs_started ON bot_runs(started_at DESC);

CREATE TABLE IF NOT EXISTS daily_stats (
  report_date DATE PRIMARY KEY,
  signals_total INTEGER NOT NULL DEFAULT 0,
  calls_total INTEGER NOT NULL DEFAULT 0,
  puts_total INTEGER NOT NULL DEFAULT 0,
  evaluations_total INTEGER NOT NULL DEFAULT 0,
  rejected_total INTEGER NOT NULL DEFAULT 0,
  accepted_total INTEGER NOT NULL DEFAULT 0,
  avg_quality_score DOUBLE PRECISION,
  avg_holding_minutes DOUBLE PRECISION,
  closed_trades INTEGER NOT NULL DEFAULT 0,
  stop_exits INTEGER NOT NULL DEFAULT 0,
  target_exits INTEGER NOT NULL DEFAULT 0,
  momentum_exits INTEGER NOT NULL DEFAULT 0,
  report_payload JSONB NOT NULL DEFAULT '{}'::jsonb,
  calculated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
