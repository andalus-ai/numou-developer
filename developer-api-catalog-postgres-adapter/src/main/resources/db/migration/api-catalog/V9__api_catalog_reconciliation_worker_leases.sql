-- M5l-i: expiring worker leases with fencing tokens for reconciliation runs.
ALTER TABLE developer_api_artifact_reconciliation_runs
    ADD COLUMN lease_owner VARCHAR(160),
    ADD COLUMN lease_token UUID,
    ADD COLUMN lease_expires_at TIMESTAMPTZ,
    ADD CONSTRAINT ck_developer_api_reconciliation_lease_shape
        CHECK ((lease_token IS NULL AND lease_owner IS NULL AND lease_expires_at IS NULL)
            OR (lease_token IS NOT NULL AND lease_owner IS NOT NULL
                AND length(btrim(lease_owner)) BETWEEN 1 AND 160 AND lease_expires_at IS NOT NULL));

CREATE INDEX ix_developer_api_reconciliation_expired_leases
    ON developer_api_artifact_reconciliation_runs (provider_tenant_id, lease_expires_at)
    WHERE state = 'RUNNING' AND lease_token IS NOT NULL;
