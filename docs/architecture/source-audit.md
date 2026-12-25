# Source Audit — Baseline and Consolidation Plan

Audit target: `main` at the time of inspection. This report records a repository-structure and selected-source audit; it is not a claim that every Java class, SQL statement, workflow, or runtime path has been exhaustively verified.

## 1. Verified module inventory

The root Maven reactor contains eight modules:

- `developer-platform-domain`
- `developer-platform-application`
- `developer-platform-postgres-adapter`
- `developer-api-catalog-domain`
- `developer-api-catalog-application`
- `developer-api-catalog-postgres-adapter`
- `developer-api-catalog-integration-adapter`
- `developer-api-catalog-rest-adapter`

The repository tree contains domain/application tests, PostgreSQL Testcontainers tests, API Catalog application reconciliation tests, and integration-adapter tests. The inventory includes 130 tracked files on the inspected main tree.

## 2. Findings and decisions

### F1 — Developer Platform currently means application registration

Evidence: the primary domain aggregate is `DeveloperApplication`; the application service and PostgreSQL store implement registration and lifecycle operations. The aggregate explicitly describes a tenant-owned integration registration and keeps credentials/gateway state outside its responsibility.

Decision: RETAIN. Do not expand this aggregate into developer identity, user profile, team directory, workspace or organization master data. Those are distinct concerns and should reuse Numou Identity and organization capabilities. Clarify the module's bounded-context name and product-facing meaning in docs before any package/module rename.

### F2 — API Catalog is a separate, coherent capability

Evidence: dedicated domain/application/PostgreSQL/integration/REST modules; `ApiProduct` owns API product/version lifecycle; REST routes expose catalog operations and use trusted execution context for tenant/actor resolution.

Decision: RETAIN as a separate capability. It may remain in this repository and be independently deployable/embeddable. Do not merge API Catalog domain into Developer Platform domain merely to reduce module count.

### F3 — API artifact governance is developer/API-specific, not generic storage

Evidence: migrations V2–V5 define API specification artifact registration, lifecycle, cleanup diagnostics, immutable cleanup audit, legal hold and retention metadata. Integration code uses `numou-document-storage-spi` for storage operations.

Decision: RETAIN API-specific metadata and governance in Developer. Keep bytes, storage provider operations and generic document lifecycle in Numou Document. Continue using the shared storage SPI; do not create a second storage abstraction/provider SDK dependency here.

### F4 — Reconciliation is a substantial operational subsystem

Evidence: migrations V6–V11 add tenant-scoped reconciliation runs/findings/observations, page receipts/completion, leases, immutable prepared pages and durable retry scheduling. Application tests cover comparator, orchestrator, worker, retry policy and tenant dispatch coordinator.

Decision: RETAIN for now. It is closely tied to API artifact registry consistency. Review its internal package size and application ports for cohesive subpackages, but do not extract a generic cross-Numou reconciliation service until a second real consumer and a stable shared contract exist.

### F5 — Reactor assumes a sibling checkout of Numou Core

Evidence: root `pom.xml` uses `../numu/core/pom.xml` as the parent relative path. CI checks out `andalus-ai/numu` as `numu` and installs the parent/framework/foundation contracts before verifying this repository.

Decision: DOCUMENT this workspace/build prerequisite. A standalone checkout is not self-sufficient without the shared parent and published/sibling Numou dependencies. Do not replace the canonical parent or introduce a competing Quarkus BOM.

### F6 — Adapter dependencies deserve a focused boundary review

Evidence: API Catalog integration adapter depends on API Catalog application, Identity application, Document Storage SPI, Quarkus Arc and Swagger Parser. REST adapter depends on application and integration adapter plus Quarkus REST/validation/OpenAPI. PostgreSQL adapter contains JDBC/Quarkus/Flyway/Testcontainers dependencies.

Decision: RETAIN current module split, but verify whether REST genuinely needs a compile-time dependency on the integration adapter. Prefer composition/bootstrap wiring in a runtime module if the REST module only needs application ports. Verify Swagger Parser is isolated to validation adapter code and does not leak types into domain/application contracts.

### F7 — Version management is partly explicit in adapters

Evidence: PostgreSQL driver, Flyway test dependencies and Testcontainers versions are declared directly in module POMs while the root inherits the shared Numou Framework parent.

Decision: Review the shared parent/BOM's managed versions before changing these declarations. Centralize only versions actually managed by the shared platform; avoid local version drift and avoid speculative upgrades.

### F8 — Tenant isolation is a strong existing design constraint

Evidence: Developer Platform migration enables and forces RLS on application, idempotency, event and outbox tables. API Catalog base and later migrations use tenant-local RLS policies and tenant-scoped composite foreign keys. AGENTS.md mandates trusted tenant/actor context and explicit tenant-scoped access.

Decision: Preserve. Extend automated migration checks to every tenant-owned table and verify connection transaction context is set/reset safely on pooled connections. RLS must remain defense in depth alongside explicit tenant predicates and trusted authorization.

## 3. Migration review priorities

The API Catalog migration history is sequential and intentionally additive:

- V1: API products, versions and scopes.
- V2–V5: artifact lifecycle, cleanup diagnostics, immutable cleanup audit and governance.
- V6–V11: reconciliation ledger, page receipts/completion, leases, prepared pages and retry schedule.

The Developer Platform has a separate V1 registry migration for application registrations, idempotency, append-only events, outbox and RLS.

Do not squash, reorder, rename, or rewrite released migrations. New corrections must be forward-only migrations with upgrade tests from representative prior schemas.

Specific verification tasks:
1. Check every API Catalog tenant-owned table in V1–V11 for ENABLE + FORCE RLS and a correct tenant policy.
2. Check whether event/outbox and reconciliation observations have explicit immutability requirements and enforcement at both database and application layers.
3. Verify all SQL statements use the documented transaction manager and tenant-local setting.
4. Test missing/blank tenant context, cross-tenant foreign keys, pooled connection reuse, and rollback behavior.
5. Verify Flyway discovery includes both the API Catalog migration location and Developer Platform migration location in actual runtime/test configuration.

## 4. Consolidation decisions

| Area | Decision | Rationale |
|---|---|---|
| DeveloperApplication registry | Retain | Clear tenant-owned application registration aggregate |
| API Catalog | Retain separately | Distinct domain and API lifecycle |
| API specification artifact governance | Retain in Developer | Developer/API-specific lifecycle metadata |
| Generic document/object storage | Reuse Numou Document | Existing shared storage SPI integration |
| Identity and actor records | Reuse Numou Identity | Avoid duplicate identity master data |
| Gateway routing/enforcement | Keep in Iket | API Catalog is metadata/discovery, not gateway runtime |
| Reconciliation engine | Retain locally for now | Current implementation is API-artifact-specific; extract only after proven reuse |
| New workspace/repository/quality modules | Defer | No source evidence yet justifies creating empty modules |

No source module should be deleted or merged in this stage.

## 5. Next implementation sequence

1. Add automated architecture tests for domain/application dependency boundaries and adapter leakage.
2. Verify migration discovery and RLS coverage across all tenant-owned tables.
3. Inspect the API Catalog REST-to-integration dependency and move composition to a runtime/bootstrap module only if dependency direction requires it.
4. Audit idempotency, outbox delivery, transaction context and pooled connection safety.
5. Verify Quarkus 4.0.2 compatibility and shared dependency management through CI.
6. Only after these checks, consider adding repository registration as the next genuinely new developer capability.

## 6. Validation status

This is a static source and repository-tree audit based on selected POMs, domain/application classes, migrations, REST resource and CI workflow. No Maven build or PostgreSQL Testcontainers suite was executed during this audit. CI must provide that evidence before this report is treated as a completed validation.
