-- M5l-k: tenant-local durable retry state and bounded due-run scheduling.
ALTER TABLE developer_api_artifact_reconciliation_runs
    ADD COLUMN consecutive_failures INTEGER NOT NULL DEFAULT 0,
    ADD COLUMN next_attempt_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    ADD COLUMN last_failure_code VARCHAR(120),
    ADD COLUMN last_failure_at TIMESTAMPTZ,
    ADD CONSTRAINT ck_developer_api_reconciliation_failure_count
        CHECK (consecutive_failures >= 0),
    ADD CONSTRAINT ck_developer_api_reconciliation_last_failure_code
        CHECK (last_failure_code IS NULL OR length(btrim(last_failure_code)) BETWEEN 1 AND 120);

CREATE INDEX ix_developer_api_reconciliation_due_runs
    ON developer_api_artifact_reconciliation_runs
       (provider_tenant_id, next_attempt_at, started_at, run_id)
    WHERE state = 'RUNNING';
