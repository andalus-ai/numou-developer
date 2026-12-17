-- M5l-f: independent source progress and durable page commit receipts.
-- Receipts are immutable evidence that a source page was committed exactly once.
ALTER TABLE developer_api_artifact_reconciliation_runs
    ADD COLUMN registry_cursor TEXT,
    ADD COLUMN storage_cursor TEXT;

CREATE TABLE developer_api_artifact_reconciliation_page_receipts (
    receipt_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    provider_tenant_id UUID NOT NULL,
    run_id UUID NOT NULL,
    source VARCHAR(16) NOT NULL CHECK (source IN ('REGISTRY', 'STORAGE')),
    idempotency_key VARCHAR(160) NOT NULL CHECK (length(btrim(idempotency_key)) BETWEEN 1 AND 160),
    payload_sha256 CHAR(64) NOT NULL CHECK (payload_sha256 ~ '^[a-f0-9]{64}$'),
    committed_revision BIGINT NOT NULL CHECK (committed_revision >= 2),
    objects_inspected BIGINT NOT NULL CHECK (objects_inspected >= 0),
    finding_count INTEGER NOT NULL CHECK (finding_count BETWEEN 0 AND 1000),
    committed_at TIMESTAMPTZ NOT NULL,
    CONSTRAINT uq_developer_api_reconciliation_page_receipt
        UNIQUE (provider_tenant_id, run_id, source, idempotency_key),
    CONSTRAINT fk_developer_api_reconciliation_page_receipt_run
        FOREIGN KEY (provider_tenant_id, run_id)
        REFERENCES developer_api_artifact_reconciliation_runs(provider_tenant_id, run_id)
        ON DELETE RESTRICT
);

CREATE INDEX ix_developer_api_reconciliation_page_receipts_run
    ON developer_api_artifact_reconciliation_page_receipts
       (provider_tenant_id, run_id, committed_at, receipt_id);

ALTER TABLE developer_api_artifact_reconciliation_page_receipts ENABLE ROW LEVEL SECURITY;
ALTER TABLE developer_api_artifact_reconciliation_page_receipts FORCE ROW LEVEL SECURITY;
CREATE POLICY tenant_isolation_developer_api_artifact_reconciliation_page_receipts
    ON developer_api_artifact_reconciliation_page_receipts
    USING (provider_tenant_id = nullif(current_setting('numou.tenant_id', true), '')::uuid)
    WITH CHECK (provider_tenant_id = nullif(current_setting('numou.tenant_id', true), '')::uuid);

CREATE FUNCTION reject_developer_api_reconciliation_page_receipt_mutation()
RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'Reconciliation page receipts are immutable';
END; $$;

CREATE TRIGGER trg_developer_api_reconciliation_page_receipt_immutable
    BEFORE UPDATE OR DELETE ON developer_api_artifact_reconciliation_page_receipts
    FOR EACH ROW EXECUTE FUNCTION reject_developer_api_reconciliation_page_receipt_mutation();

CREATE TRIGGER trg_developer_api_reconciliation_page_receipt_no_truncate
    BEFORE TRUNCATE ON developer_api_artifact_reconciliation_page_receipts
    FOR EACH STATEMENT EXECUTE FUNCTION reject_developer_api_reconciliation_page_receipt_mutation();
