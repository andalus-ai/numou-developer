# Developer Capability Catalog

This catalog defines the intended capability boundaries for Numou Developer. A catalog entry is not proof that a module is implemented; implementation status must be verified against source code and tests before release claims are made.

## Core capabilities

| Capability | Owns | Explicitly does not own | Status |
|---|---|---|---|
| Developer Platform | Developer-facing platform context, registrations, platform policies and composition | Identity provider, organization master data, project planning, billing | Existing foundation; audit required |
| Developer Workspace | Developer workspace preferences, workspace configuration and membership references | Identity records or organization master data | Proposed; inspect for existing overlap |
| Repository Management | Provider-neutral repository registration, ownership references, repository metadata and webhook normalization | Git hosting, source control execution, issue/project planning | Proposed; inspect for existing overlap |
| API Catalog | API/service registration, specifications, versions, ownership metadata, lifecycle and discovery | Gateway routing/enforcement and runtime traffic policy | Existing capability; preserve boundary |
| Developer Artifact | Developer-specific artifact metadata, provenance and lifecycle coordination | Generic document/object storage and provider SDK ownership | Existing reconciliation work; audit required |
| Developer Automation | Developer workflow definitions/references, templates and automation integration | Workflow engine/runtime execution | Proposed; integrate Gamelan |
| Engineering Quality | Normalized quality observations, quality policy metadata and trend read models | Scanner/compiler/test runner implementation | Proposed |
| Developer Integration | Provider connection metadata, adapter contracts and integration health | Credentials vault, identity, generic connector runtime | Proposed; reuse shared contracts |
| Developer Portal | Developer-facing aggregation and discovery experience | Duplicated domain ownership or a second identity/authorization system | Future composition capability |

## Placement rules

- Keep independently useful domain capabilities in separate modules when they have distinct models, persistence, lifecycle, or provider integrations.
- Do not create a module solely to wrap or rename another module.
- Split domain, application, ports/contracts, and infrastructure adapters according to actual dependency direction; do not create empty layers pre-emptively.
- A capability may be embedded in a modular monolith or deployed independently without changing its domain ownership.
- Shared contracts belong in their owning Numou foundation/capability repository, not copied into this repository.
- New modules require catalog registration, an owner, documented inbound/outbound contracts, tenant/security model, persistence strategy, and tests.

## Provider strategy

Repository and CI/CD providers are adapters. The core model must not depend on GitHub-specific DTOs, webhook payloads, SDKs, or identifiers. Preserve provider-native identifiers as adapter metadata while exposing stable internal identifiers.

## Status vocabulary

- **Existing**: source module is present; completeness still requires validation.
- **Existing foundation; audit required**: code exists but ownership/completeness has not been fully verified.
- **Proposed**: target capability; do not assume implementation exists.
- **Future**: composition or product-facing capability deferred until foundations are stable.
