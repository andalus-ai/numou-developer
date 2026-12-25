# Numou Developer

Numou Developer provides reusable, tenant-aware developer-platform capabilities for individuals, engineering teams, and organizations.

It manages developer-facing engineering context and integrations. It does **not** replace Numou Project, Numou IT, Numou Identity, Numou Document, Gamelan, Iket, Numou Finance, or Numou AI.

## Scope

- Developer platform and workspace context
- Repository registration and provider-neutral repository metadata
- API catalog and developer-facing API discovery
- Developer-specific artifact metadata and lifecycle coordination
- Engineering automation integration
- Engineering quality signals and normalized reports
- Developer portal and integration contracts

See [the capability catalog](docs/capability-catalog.md) and [ownership boundaries](docs/architecture/ownership.md) before adding or moving a capability.

## Architecture principles

1. Keep domain and application modules framework- and provider-neutral.
2. Treat GitHub, GitLab, Bitbucket, CI providers, and storage providers as replaceable adapters.
3. Reuse published Numou contracts instead of duplicating identity, organization, project, document, workflow, notification, billing, or AI services.
4. Derive tenant and actor from trusted execution context; never trust request-supplied identity or tenant authority.
5. Make tenant-owned persistence explicitly tenant-scoped, with PostgreSQL RLS where PostgreSQL is used.
6. Use versioned contracts, idempotent event handling, transactional outbox patterns, and attributable audit records.
7. Preserve backward compatibility and existing module responsibilities during consolidation.

## Existing implementation

The repository currently includes Developer Platform and API Catalog modules, plus artifact-reconciliation implementation guidance in AGENTS.md. Treat the catalog as the target capability map, not a claim that every listed capability is already implemented.

Before adding a new module, inspect the repository and the Numou capability catalog to reuse existing code and contracts.

## Build and runtime

- Java 21.
- Use the shared Numou Framework Quarkus platform version; do not introduce a competing local Quarkus BOM.
- Run the relevant Maven reactor and PostgreSQL Testcontainers tests.
- Report test results only when supported by actual CI or local execution evidence.

## Repository guidance

Read AGENTS.md for mandatory engineering, tenancy, integrity, and implementation constraints.
