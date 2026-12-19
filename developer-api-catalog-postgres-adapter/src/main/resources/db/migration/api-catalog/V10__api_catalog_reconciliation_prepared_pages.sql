-- M5l-j: immutable write-ahead payloads for prepared reconciliation pages.
-- A row remains pending until its matching immutable ledger page receipt is committed.
CREATE TABLE developer_api_artifact_reconciliation_prepared_pages (
    prepared_page_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    provider_tenant_id UUID NOT NULL,
    run_id UUID NOT NULL,
    source VARCHAR(16) NOT NULL CHECK (source IN ('REGISTRY', 'STORAGE')),
    idempotency_key VARCHAR(160) NOT NULL
        CHECK (length(btrim(idempotency_key)) BETWEEN 1 AND 160),
    payload_sha256 CHAR(64) NOT NULL CHECK (payload_sha256 ~ '^[a-f0-9]{64}$'),
    page_payload JSONB NOT NULL,
    prepared_at TIMESTAMPTZ NOT NULL,
    CONSTRAINT uq_developer_api_reconciliation_prepared_page
        UNIQUE (provider_tenant_id, run_id, source, idempotency_key),
    CONSTRAINT fk_developer_api_reconciliation_prepared_page_run
        FOREIGN KEY (provider_tenant_id, run_id)
        REFERENCES developer_api_artifact_reconciliation_runs(provider_tenant_id, run_id)
        ON DELETE RESTRICT,
    CONSTRAINT ck_developer_api_reconciliation_prepared_page_size
        CHECK (pg_column_size(page_payload) <= 8388608)
);

CREATE INDEX ix_developer_api_reconciliation_prepared_page_pending
    ON developer_api_artifact_reconciliation_prepared_pages
       (provider_tenant_id, run_id, prepared_at, prepared_page_id);

ALTER TABLE developer_api_artifact_reconciliation_prepared_pages ENABLE ROW LEVEL SECURITY;
ALTER TABLE developer_api_artifact_reconciliation_prepared_pages FORCE ROW LEVEL SECURITY;
CREATE POLICY tenant_isolation_developer_api_artifact_reconciliation_prepared_pages
    ON developer_api_artifact_reconciliation_prepared_pages
    USING (provider_tenant_id = nullif(current_setting('numou.tenant_id', true), '')::uuid)
    WITH CHECK (provider_tenant_id = nullif(current_setting('numou.tenant_id', true), '')::uuid);

CREATE FUNCTION reject_developer_api_reconciliation_prepared_page_mutation()
RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'Prepared reconciliation pages are immutable';
END; $$;

CREATE TRIGGER trg_developer_api_reconciliation_prepared_page_immutable
    BEFORE UPDATE OR DELETE ON developer_api_artifact_reconciliation_prepared_pages
    FOR EACH ROW EXECUTE FUNCTION reject_developer_api_reconciliation_prepared_page_mutation();

CREATE TRIGGER trg_developer_api_reconciliation_prepared_page_no_truncate
    BEFORE TRUNCATE ON developer_api_artifact_reconciliation_prepared_pages
    FOR EACH STATEMENT EXECUTE FUNCTION reject_developer_api_reconciliation_prepared_page_mutation();
