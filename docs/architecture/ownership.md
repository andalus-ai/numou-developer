# Capability Ownership Boundaries

Numou Developer is the developer-facing engineering capability layer. It coordinates developer context and integrations while delegating generic platform responsibilities to their owning Numou services.

## Ownership matrix

| Concern | Owner | Numou Developer integration |
|---|---|---|
| Authentication, identity lifecycle and identity records | Numou Identity | References trusted actor/principal identifiers |
| Organization and tenant master data | Shared Numou organization/tenant capabilities | Consumes authorized organization and tenant context |
| Project planning, tasks, schedules and project governance | Numou Project | Links repositories and engineering activity to projects |
| IT assets, infrastructure and IT operations | Numou IT | Consumes service/environment references where appropriate |
| API gateway routing and enforcement | Iket | Publishes API metadata and discovery information; does not enforce gateway traffic |
| API/service catalog and developer-facing discovery | Numou Developer | Owns catalog metadata, specifications and lifecycle |
| Generic documents and object storage | Numou Document | Stores developer artifact references/metadata and uses storage contracts |
| Workflow orchestration and execution | Gamelan | Defines/integrates developer automation use cases |
| Notification delivery | Numou Notification | Emits notification intents through published contracts |
| Subscription, invoicing and accounting | Numou Finance | Exposes product/usage metadata through contracts; does not implement billing |
| AI runtime, agents and model orchestration | Numou AI / Andalus | Supplies engineering context, tools and policy constraints |
| Developer engineering context, repository catalog and quality observations | Numou Developer | Owns these developer-specific capabilities |

## Boundary rules

1. Do not duplicate identity, access-control, tenant, organization, billing, document-storage, workflow, notification, or AI runtime services.
2. Do not make Numou Developer a project-management system or IT service-management system.
3. Do not place gateway routing, authentication enforcement, rate limiting, or traffic proxying in API Catalog.
4. Do not persist secrets in developer integration records. Store secret references and delegate secret custody to the approved security/secret-management capability.
5. Do not let provider DTOs or SDKs cross into domain/application modules.
6. Use versioned APIs/events and explicit ownership for cross-repository contracts.
7. Cross-module references must be tenant-safe and must not create cross-tenant foreign-key or lookup paths.
8. When a responsibility is ambiguous, document the proposed owner and integration contract before moving code.

## Change-control checklist

Before introducing or relocating a capability, record:
- Business responsibility and owning module.
- Existing implementation search performed across Numou repositories.
- Domain entities and invariants.
- Inbound and outbound ports/contracts.
- Tenant, actor, authorization and audit requirements.
- Persistence ownership and migration compatibility.
- Provider adapters and failure/retry semantics.
- Tests proving isolation, idempotency and compatibility.
