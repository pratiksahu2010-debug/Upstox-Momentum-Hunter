ALTER TABLE telegram_outbox ALTER COLUMN signal_id DROP NOT NULL;
ALTER TABLE telegram_outbox
  ADD COLUMN IF NOT EXISTS event_id BIGINT REFERENCES feed_events(id);
CREATE UNIQUE INDEX IF NOT EXISTS ix_telegram_outbox_event_id
  ON telegram_outbox(event_id) WHERE event_id IS NOT NULL;
DO $$
BEGIN
  IF NOT EXISTS (
    SELECT 1 FROM pg_constraint
    WHERE conname = 'telegram_outbox_one_parent'
      AND conrelid = 'telegram_outbox'::regclass
  ) THEN
    ALTER TABLE telegram_outbox
      ADD CONSTRAINT telegram_outbox_one_parent
      CHECK ((signal_id IS NOT NULL) <> (event_id IS NOT NULL));
  END IF;
END $$;
