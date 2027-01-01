ALTER TABLE telegram_outbox DROP CONSTRAINT IF EXISTS telegram_outbox_status_check;
ALTER TABLE telegram_outbox ADD CONSTRAINT telegram_outbox_status_check
  CHECK (status IN ('pending','sending','retry','sent','uncertain','failed'));
ALTER TABLE telegram_outbox ADD COLUMN IF NOT EXISTS failed_at TIMESTAMPTZ;
ALTER TABLE telegram_outbox ADD COLUMN IF NOT EXISTS last_attempt_at TIMESTAMPTZ;
CREATE INDEX IF NOT EXISTS ix_telegram_outbox_delivery_state
  ON telegram_outbox(status,created_at DESC);
