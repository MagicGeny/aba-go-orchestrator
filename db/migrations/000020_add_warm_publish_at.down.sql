BEGIN;

ALTER TABLE tenant_daily_quotas
    DROP COLUMN IF EXISTS last_warm_publish_at;

COMMIT;
