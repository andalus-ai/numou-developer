# Repository agent guidance

## Architecture
- Keep Developer Platform capabilities modular; reuse Numou Foundation, Identity, Document Storage and other published capability contracts instead of creating duplicate domain services.
- Preserve the API Catalog boundaries: domain and application modules must not depend on Quarkus, JDBC, PostgreSQL, S3/RustFS SDKs, or REST transport types.
- Keep provider-specific storage behavior behind the shared `numou-document-storage-spi` contract. Never access a bucket or provider SDK from API Catalog domain/application code.
- Derive tenant and actor from trusted execution context. Never accept either as authority from request DTOs, object metadata, or continuation tokens.

## Data integrity and tenancy
- All API Catalog PostgreSQL reads/writes must use `ApiCatalogJdbcTransactionManager` and tenant-local `numou.tenant_id` context.
- Every new tenant-owned table must enable and FORCE PostgreSQL RLS, with explicit tenant-scoped foreign keys and supporting indexes.
- Immutable artifact identity, digests, lifecycle history, cleanup audit, and reconciliation observations must remain immutable/append-only as appropriate.
- M5l reconciliation is read-only against artifact lifecycle rows and object bytes. Findings must never trigger lifecycle transitions, overwrite objects, or deletion.
- Treat provider inventory as eventually consistent. A single missing or unregistered observation is not proof of abandonment.
- Persist bounded metadata only; never persist object bytes, signed URLs, credentials, raw provider responses, or tenant IDs in metric labels.

## Build and runtime
- Use Java 21 and the shared Numou Framework Quarkus platform version. The framework parent currently manages Quarkus 4.0.2; do not add a competing local BOM/version override unless the shared framework migration requires it.
- Keep pure domain/application modules framework-neutral.
- Run the Developer Platform Maven reactor and PostgreSQL Testcontainers tests in CI. Do not report tests as passing unless the workflow confirms it.
