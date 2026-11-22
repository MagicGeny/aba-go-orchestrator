-- Warm-contact send spacing: the timestamp of the last reserved warm slot is
-- stored separately from last_cold_publish_at so cold and warm intervals stay
-- fully independent per tenant and day.
BEGIN;

ALTER TABLE tenant_daily_quotas
    ADD COLUMN IF NOT EXISTS last_warm_publish_at TIMESTAMPTZ;

COMMIT;
