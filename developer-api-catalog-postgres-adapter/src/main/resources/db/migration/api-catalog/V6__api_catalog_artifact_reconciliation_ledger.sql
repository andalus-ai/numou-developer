-- M5l-a: durable, tenant-isolated reconciliation runs, findings and immutable observations.
-- Reconciliation is read-only: these tables do not mutate the artifact lifecycle registry.
CREATE TABLE developer_api_artifact_reconciliation_runs (
    run_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    provider_tenant_id UUID NOT NULL,
    scan_mode VARCHAR(32) NOT NULL CHECK (scan_mode IN (
        'REGISTRY_TO_STORAGE', 'STORAGE_TO_REGISTRY', 'FULL'
    )),
    state VARCHAR(16) NOT NULL CHECK (state IN (
        'RUNNING', 'COMPLETED', 'PARTIAL', 'FAILED', 'CANCELLED'
    )),
    actor_reference VARCHAR(160) NOT NULL CHECK (length(btrim(actor_reference)) BETWEEN 1 AND 160),
    correlation_id VARCHAR(160),
    continuation_cursor TEXT,
    pages_inspected BIGINT NOT NULL DEFAULT 0 CHECK (pages_inspected >= 0),
    objects_inspected BIGINT NOT NULL DEFAULT 0 CHECK (objects_inspected >= 0),
    failure_code VARCHAR(120),
    revision BIGINT NOT NULL DEFAULT 1 CHECK (revision >= 1),
    started_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    completed_at TIMESTAMPTZ,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT uq_developer_api_reconciliation_run_tenant_id UNIQUE (provider_tenant_id, run_id),
    CONSTRAINT ck_developer_api_reconciliation_run_completion
        CHECK ((state IN ('RUNNING') AND completed_at IS NULL)
            OR (state IN ('COMPLETED', 'PARTIAL', 'FAILED', 'CANCELLED') AND completed_at IS NOT NULL))
);

CREATE INDEX ix_developer_api_reconciliation_runs_tenant_started
    ON developer_api_artifact_reconciliation_runs (provider_tenant_id, started_at DESC, run_id);

CREATE UNIQUE INDEX uq_developer_api_reconciliation_runs_active
    ON developer_api_artifact_reconciliation_runs (provider_tenant_id, scan_mode, started_at)
    WHERE state = 'RUNNING';

CREATE TABLE developer_api_artifact_reconciliation_findings (
    finding_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    provider_tenant_id UUID NOT NULL,
    finding_key CHAR(64) NOT NULL CHECK (finding_key ~ '^[a-f0-9]{64}$'),
    finding_type VARCHAR(32) NOT NULL CHECK (finding_type IN (
        'OBJECT_MISSING', 'DIGEST_MISMATCH', 'METADATA_MISMATCH',
        'UNREGISTERED_OBJECT', 'VERIFIED'
    )),
    product_id UUID,
    api_version VARCHAR(80),
    artifact_reference VARCHAR(1024) NOT NULL CHECK (
        length(btrim(artifact_reference)) BETWEEN 1 AND 1024
    ),
    expected_sha256 CHAR(64) CHECK (expected_sha256 IS NULL OR expected_sha256 ~ '^[a-f0-9]{64}$'),
    observed_sha256 CHAR(64) CHECK (observed_sha256 IS NULL OR observed_sha256 ~ '^[a-f0-9]{64}$'),
    expected_content_length BIGINT CHECK (expected_content_length IS NULL OR expected_content_length >= 0),
    observed_content_length BIGINT CHECK (observed_content_length IS NULL OR observed_content_length >= 0),
    observed_content_type VARCHAR(160),
    observed_last_modified TIMESTAMPTZ,
    resolution_state VARCHAR(16) NOT NULL DEFAULT 'OPEN'
        CHECK (resolution_state IN ('OPEN', 'ACKNOWLEDGED', 'RESOLVED', 'FALSE_POSITIVE')),
    acknowledged_actor VARCHAR(160),
    acknowledgement_reason VARCHAR(500),
    acknowledged_at TIMESTAMPTZ,
    first_seen_at TIMESTAMPTZ NOT NULL,
    last_seen_at TIMESTAMPTZ NOT NULL,
    observation_count BIGINT NOT NULL DEFAULT 1 CHECK (observation_count >= 1),
    resolution_actor VARCHAR(160),
    resolution_reason VARCHAR(500),
    resolved_at TIMESTAMPTZ,
    CONSTRAINT uq_developer_api_reconciliation_finding
        UNIQUE (provider_tenant_id, finding_key),
    CONSTRAINT uq_developer_api_reconciliation_finding_tenant_id
        UNIQUE (provider_tenant_id, finding_id),
    CONSTRAINT ck_developer_api_reconciliation_finding_product
        CHECK ((product_id IS NULL) = (api_version IS NULL)),
    CONSTRAINT ck_developer_api_reconciliation_finding_resolution
        CHECK (
            (resolution_state = 'OPEN'
                AND acknowledged_actor IS NULL AND acknowledgement_reason IS NULL AND acknowledged_at IS NULL
                AND resolution_actor IS NULL AND resolution_reason IS NULL AND resolved_at IS NULL)
            OR (resolution_state = 'ACKNOWLEDGED'
                AND acknowledged_actor IS NOT NULL AND length(btrim(acknowledged_actor)) BETWEEN 1 AND 160
                AND acknowledgement_reason IS NOT NULL AND length(btrim(acknowledgement_reason)) BETWEEN 1 AND 500
                AND acknowledged_at IS NOT NULL
                AND resolution_actor IS NULL AND resolution_reason IS NULL AND resolved_at IS NULL)
            OR (resolution_state IN ('RESOLVED', 'FALSE_POSITIVE')
                AND resolution_actor IS NOT NULL AND length(btrim(resolution_actor)) BETWEEN 1 AND 160
                AND resolution_reason IS NOT NULL AND length(btrim(resolution_reason)) BETWEEN 1 AND 500
                AND resolved_at IS NOT NULL)
        ),
    CONSTRAINT fk_developer_api_reconciliation_finding_artifact
        FOREIGN KEY (provider_tenant_id, product_id, api_version)
        REFERENCES developer_api_artifacts(provider_tenant_id, product_id, api_version)
        ON DELETE RESTRICT
);

CREATE INDEX ix_developer_api_reconciliation_findings_open
    ON developer_api_artifact_reconciliation_findings
       (provider_tenant_id, resolution_state, finding_type, last_seen_at DESC);

CREATE INDEX ix_developer_api_reconciliation_findings_artifact
    ON developer_api_artifact_reconciliation_findings
       (provider_tenant_id, artifact_reference, last_seen_at DESC);

CREATE TABLE developer_api_artifact_reconciliation_observations (
    observation_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    provider_tenant_id UUID NOT NULL,
    finding_id UUID NOT NULL,
    run_id UUID NOT NULL,
    observed_sha256 CHAR(64) CHECK (observed_sha256 IS NULL OR observed_sha256 ~ '^[a-f0-9]{64}$'),
    observed_content_length BIGINT CHECK (observed_content_length IS NULL OR observed_content_length >= 0),
    observed_content_type VARCHAR(160),
    observed_last_modified TIMESTAMPTZ,
    observed_at TIMESTAMPTZ NOT NULL,
    CONSTRAINT fk_developer_api_reconciliation_observation_finding
        FOREIGN KEY (provider_tenant_id, finding_id)
        REFERENCES developer_api_artifact_reconciliation_findings(provider_tenant_id, finding_id)
        ON DELETE RESTRICT,
    CONSTRAINT fk_developer_api_reconciliation_observation_run
        FOREIGN KEY (provider_tenant_id, run_id)
        REFERENCES developer_api_artifact_reconciliation_runs(provider_tenant_id, run_id)
        ON DELETE RESTRICT
);

CREATE INDEX ix_developer_api_reconciliation_observations_history
    ON developer_api_artifact_reconciliation_observations
       (provider_tenant_id, finding_id, observed_at DESC, observation_id);

CREATE FUNCTION guard_developer_api_reconciliation_run() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF NEW.run_id <> OLD.run_id OR NEW.provider_tenant_id <> OLD.provider_tenant_id
       OR NEW.scan_mode <> OLD.scan_mode OR NEW.actor_reference <> OLD.actor_reference
       OR NEW.started_at <> OLD.started_at THEN
        RAISE EXCEPTION 'Reconciliation run identity is immutable';
    END IF;
    IF OLD.state <> 'RUNNING' AND NEW.state <> OLD.state THEN
        RAISE EXCEPTION 'Completed reconciliation runs are terminal';
    END IF;
    IF NEW.pages_inspected < OLD.pages_inspected OR NEW.objects_inspected < OLD.objects_inspected
       OR NEW.revision <> OLD.revision + 1 THEN
        RAISE EXCEPTION 'Reconciliation run progress must be monotonic and revisioned';
    END IF;
    NEW.updated_at = now();
    RETURN NEW;
END; $$;

CREATE TRIGGER trg_developer_api_reconciliation_run_guard
    BEFORE UPDATE ON developer_api_artifact_reconciliation_runs
    FOR EACH ROW EXECUTE FUNCTION guard_developer_api_reconciliation_run();

CREATE FUNCTION reject_developer_api_reconciliation_observation_mutation()
RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'Reconciliation observations are append-only';
END; $$;

CREATE TRIGGER trg_developer_api_reconciliation_observation_immutable
    BEFORE UPDATE OR DELETE ON developer_api_artifact_reconciliation_observations
    FOR EACH ROW EXECUTE FUNCTION reject_developer_api_reconciliation_observation_mutation();

CREATE TRIGGER trg_developer_api_reconciliation_observation_no_truncate
    BEFORE TRUNCATE ON developer_api_artifact_reconciliation_observations
    FOR EACH STATEMENT EXECUTE FUNCTION reject_developer_api_reconciliation_observation_mutation();

DO $$
DECLARE table_name TEXT;
BEGIN
    FOREACH table_name IN ARRAY ARRAY[
        'developer_api_artifact_reconciliation_runs',
        'developer_api_artifact_reconciliation_findings',
        'developer_api_artifact_reconciliation_observations'
    ] LOOP
        EXECUTE format('ALTER TABLE %I ENABLE ROW LEVEL SECURITY', table_name);
        EXECUTE format('ALTER TABLE %I FORCE ROW LEVEL SECURITY', table_name);
        EXECUTE format(
            'CREATE POLICY %I ON %I USING (provider_tenant_id = nullif(current_setting(''numou.tenant_id'', true), '''')::uuid) WITH CHECK (provider_tenant_id = nullif(current_setting(''numou.tenant_id'', true), '''')::uuid)',
            'tenant_isolation_' || table_name, table_name
        );
    END LOOP;
END; $$;
