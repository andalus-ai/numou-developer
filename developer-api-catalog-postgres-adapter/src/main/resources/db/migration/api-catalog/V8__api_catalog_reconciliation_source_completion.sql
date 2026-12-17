-- M5l-g: explicit per-source exhaustion and deterministic FULL-mode scheduling.
ALTER TABLE developer_api_artifact_reconciliation_runs
    ADD COLUMN registry_complete BOOLEAN NOT NULL DEFAULT FALSE,
    ADD COLUMN storage_complete BOOLEAN NOT NULL DEFAULT FALSE,
    ADD COLUMN last_page_source VARCHAR(16)
        CHECK (last_page_source IS NULL OR last_page_source IN ('REGISTRY', 'STORAGE'));

-- A source may be marked complete only after its terminal page is durably committed.
-- The ledger adapter enforces this invariant in the same transaction as the page receipt.
