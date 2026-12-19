package tech.kayys.numou.developer.apicatalog.rest;

import io.smallrye.mutiny.Uni;
import jakarta.inject.Inject;
import jakarta.validation.Valid;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Pattern;
import jakarta.validation.constraints.Size;
import jakarta.ws.rs.*;
import jakarta.ws.rs.core.MediaType;
import jakarta.ws.rs.core.Response;
import org.eclipse.microprofile.openapi.annotations.Operation;
import org.eclipse.microprofile.openapi.annotations.tags.Tag;
import tech.kayys.numou.developer.apicatalog.application.command.*;
import tech.kayys.numou.developer.apicatalog.application.query.*;
import tech.kayys.numou.foundation.application.page.Page;
import tech.kayys.numou.foundation.application.page.PageRequest;
import tech.kayys.numou.foundation.application.context.ExecutionContextProvider;
import tech.kayys.numou.developer.apicatalog.application.port.ApiCatalogAuthorizationPort;
import tech.kayys.numou.developer.apicatalog.application.port.ArtifactReconciliationLedger;
import tech.kayys.numou.developer.apicatalog.application.port.ReconciliationOperationalSnapshot;
import tech.kayys.numou.developer.apicatalog.application.port.ArtifactReconciliationLedger.FindingDisposition;

import java.net.URI;
import java.util.List;
import java.util.UUID;

/**
 * Tenant-scoped provider API catalog endpoints. Tenant and actor identity are
 * intentionally absent from request DTOs and are resolved by trusted execution context.
 */
@Path("/api/v1/developer/api-products")
@Consumes(MediaType.APPLICATION_JSON)
@Produces(MediaType.APPLICATION_JSON)
@Tag(name = "Developer API Catalog")
public class ApiCatalogResource {
    private static final int DEFAULT_PAGE_SIZE = 25;
    private static final int MAX_PAGE_SIZE = 100;

    public record CreateProductRequest(
            @NotBlank @Size(max = 160) String name,
            @NotBlank @Pattern(regexp = "[a-z0-9]+(?:-[a-z0-9]+)*") @Size(max = 80) String slug,
            @Size(max = 2000) String description) { }

    public record ScopeRequest(@NotBlank @Pattern(regexp = "[a-zA-Z0-9][a-zA-Z0-9:._-]{0,99}") String name,
                               @NotBlank @Size(max = 500) String description) { }

    public record AddVersionRequest(
            @NotBlank @Pattern(regexp = "[0-9]+\\.[0-9]+\\.[0-9]+(?:[-+][0-9A-Za-z.-]+)?") String version,
            @NotBlank @Pattern(regexp = "3\\.0|3\\.1") String openApiVersion,
            @NotBlank @Size(max = 1024) String artifactReference,
            @NotBlank @Pattern(regexp = "[a-fA-F0-9]{64}") String sha256,
            @Size(max = 100) List<@Valid ScopeRequest> scopes) {
        public AddVersionRequest { scopes = scopes == null ? List.of() : List.copyOf(scopes); }
    }

    public record LegalHoldRequest(@NotNull Boolean held, @NotBlank @Size(max = 500) String reason) { }

    public record RetentionRequest(@NotNull java.time.Instant retentionUntil,
                                   @NotBlank @Size(max = 500) String reason) { }

    public record PageResponse<T>(List<T> content, long totalElements, int page, int size, int totalPages) { }

    @Inject CreateApiProductCommandHandler createProduct;
    @Inject ListApiProductsQueryHandler listProducts;
    @Inject GetApiProductQueryHandler getProduct;
    @Inject AddApiVersionCommandHandler addVersion;
    @Inject PublishApiVersionCommandHandler publishVersion;
    @Inject DeprecateApiVersionCommandHandler deprecateVersion;
    @Inject RetireApiVersionCommandHandler retireVersion;
    @Inject UploadApiSpecificationCommandHandler uploadSpecification;
    @Inject GetApiSpecificationArtifactQueryHandler getSpecificationArtifact;
    @Inject SetApiArtifactLegalHoldCommandHandler setArtifactLegalHold;
    @Inject ExtendApiArtifactRetentionCommandHandler extendArtifactRetention;
    @Inject GetApiArtifactGovernanceQueryHandler getArtifactGovernance;
    @Inject ArtifactReconciliationLedger reconciliationLedger;
    @Inject ReconciliationOperationalSnapshot reconciliationOperationalSnapshot;
    @Inject ApiCatalogAuthorizationPort catalogAuthorization;
    @Inject ExecutionContextProvider executionContexts;

    @POST
    @Operation(summary = "Register an API product for the authenticated provider tenant")
    public Uni<Response> create(@Valid CreateProductRequest request) {
        return createProduct.handle(new CreateApiProductCommand(request.name(), request.slug(), request.description()))
                .map(id -> Response.created(URI.create("/api/v1/developer/api-products/" + id.value()))
                        .entity(new CreatedProductResponse(id.value())).build());
    }

    public record CreatedProductResponse(UUID id) { }

    @GET
    @Operation(summary = "List API products visible to the authenticated provider tenant")
    public Uni<PageResponse<ApiProductView>> list(@QueryParam("page") @DefaultValue("0") int page,
                                                   @QueryParam("size") @DefaultValue("25") int size) {
        if (page < 0 || size < 1 || size > MAX_PAGE_SIZE) {
            throw new BadRequestException("page must be non-negative and size must be between 1 and " + MAX_PAGE_SIZE);
        }
        return listProducts.handle(new ListApiProductsQuery(PageRequest.of(page, size)))
                .map(result -> pageResponse(result));
    }

    private static PageResponse<ApiProductView> pageResponse(Page<ApiProductView> page) {
        int totalPages = page.size() == 0 ? 0 : (int) Math.ceil((double) page.totalElements() / page.size());
        return new PageResponse<>(page.content(), page.totalElements(), page.page(), page.size(), totalPages);
    }

    @GET
    @Path("/{productId}")
    @Operation(summary = "Get an API product and its version metadata")
    public Uni<ApiProductView> get(@PathParam("productId") UUID productId) {
        return getProduct.handle(new GetApiProductQuery(productId.toString()));
    }

    public record UploadArtifactResponse(String artifactReference, String sha256, long contentLength, String contentType) { }

    @POST
    @Path("/{productId}/versions/{version}/specification")
    @Consumes({"application/yaml", "application/x-yaml", "text/yaml", MediaType.APPLICATION_JSON})
    @Operation(summary = "Upload an immutable OpenAPI YAML or JSON artifact for a draft version")
    public Uni<UploadArtifactResponse> uploadSpecification(@PathParam("productId") UUID productId,
                                                            @PathParam("version") String version,
                                                            @HeaderParam("Content-Type") String contentType,
                                                            byte[] content) {
        return uploadSpecification.handle(new UploadApiSpecificationCommand(productId, version, content,
                        contentType == null ? "application/octet-stream" : contentType))
                .map(result -> new UploadArtifactResponse(result.artifactReference(), result.sha256(),
                        result.contentLength(), result.contentType()));
    }

    @GET
    @Path("/{productId}/versions/{version}/specification")
    @Produces({"application/yaml", "application/x-yaml", "text/yaml", MediaType.APPLICATION_JSON})
    @Operation(summary = "Download an authorized, integrity-verified OpenAPI specification artifact")
    public Uni<Response> downloadSpecification(@PathParam("productId") UUID productId,
                                                @PathParam("version") String version) {
        return getSpecificationArtifact.handle(new GetApiSpecificationArtifactQuery(productId, version))
                .map(artifact -> {
                    String mediaType = switch (artifact.contentType()) {
                        case "application/yaml", "application/x-yaml", "text/yaml", MediaType.APPLICATION_JSON ->
                                artifact.contentType();
                        default -> throw new InternalServerErrorException("Stored OpenAPI artifact has an unsupported media type");
                    };
                    return Response.ok(artifact.content(), mediaType)
                            .header("ETag", "\"" + artifact.sha256() + "\"")
                            .header("X-Content-SHA256", artifact.sha256())
                            .header("Cache-Control", "private, no-store")
                            .header("X-Content-Type-Options", "nosniff")
                            .build();
                });
    }

    @POST
    @Path("/{productId}/versions")
    @Operation(summary = "Register a draft API version referencing a validated artifact")
    public Uni<Response> addVersion(@PathParam("productId") UUID productId, @Valid AddVersionRequest request) {
        var scopes = request.scopes().stream()
                .map(scope -> new AddApiVersionCommand.ScopeDefinition(scope.name(), scope.description()))
                .toList();
        var command = new AddApiVersionCommand(productId.toString(), request.version(), request.openApiVersion(),
                request.artifactReference(), request.sha256(), scopes);
        return addVersion.handle(command).replaceWith(Response.status(Response.Status.CREATED).build());
    }

    @POST
    @Path("/{productId}/versions/{version}/publish")
    @Operation(summary = "Validate the stored OpenAPI artifact and publish a version")
    public Uni<Response> publish(@PathParam("productId") UUID productId, @PathParam("version") String version) {
        return publishVersion.handle(new PublishApiVersionCommand(productId.toString(), version))
                .replaceWith(Response.noContent().build());
    }

    @POST
    @Path("/{productId}/versions/{version}/deprecate")
    @Operation(summary = "Deprecate a published API version")
    public Uni<Response> deprecate(@PathParam("productId") UUID productId, @PathParam("version") String version) {
        return deprecateVersion.handle(new DeprecateApiVersionCommand(productId.toString(), version))
                .replaceWith(Response.noContent().build());
    }


    @GET
    @Path("/{productId}/versions/{version}/governance")
    @Operation(summary = "Get artifact retention, legal-hold and cleanup governance state")
    public Uni<tech.kayys.numou.developer.apicatalog.application.port.ApiArtifactGovernanceRepository.ArtifactGovernanceView>
            getArtifactGovernance(@PathParam("productId") UUID productId,
                                  @PathParam("version") String version) {
        return getArtifactGovernance.handle(new GetApiArtifactGovernanceQuery(productId, version));
    }

    @PUT
    @Path("/{productId}/versions/{version}/legal-hold")
    @Operation(summary = "Apply or release a legal hold on an API specification artifact")
    public Uni<Response> setArtifactLegalHold(@PathParam("productId") UUID productId,
                                              @PathParam("version") String version,
                                              @Valid LegalHoldRequest request) {
        return setArtifactLegalHold.handle(new SetApiArtifactLegalHoldCommand(
                        productId, version, request.held(), request.reason()))
                .replaceWith(Response.noContent().build());
    }

    @PUT
    @Path("/{productId}/versions/{version}/retention")
    @Operation(summary = "Extend the retention deadline for an API specification artifact")
    public Uni<Response> extendArtifactRetention(@PathParam("productId") UUID productId,
                                                  @PathParam("version") String version,
                                                  @Valid RetentionRequest request) {
        return extendArtifactRetention.handle(new ExtendApiArtifactRetentionCommand(
                        productId, version, request.retentionUntil(), request.reason()))
                .replaceWith(Response.noContent().build());
    }


    public record ReconciliationRunsResponse(List<ArtifactReconciliationLedger.RunSnapshot> items,
                                             long total, int page, int size) { }
    public record ReconciliationFindingsResponse(List<ArtifactReconciliationLedger.FindingView> items,
                                                 long total, int page, int size) { }
    public record FindingDispositionRequest(@NotBlank @Size(max = 500) String reason) { }

    @GET
    @Path("/artifact-reconciliation/operations")
    @Operation(summary = "Get tenant-scoped reconciliation backlog, retry, lease and recovery health")
    public Uni<ReconciliationOperationalSnapshot.Snapshot> getReconciliationOperations() {
        var context = executionContexts.current();
        var tenant = context.requireTenant();
        return catalogAuthorization.requireCanRead(context, tenant)
                .chain(() -> reconciliationOperationalSnapshot.capture(tenant, context.now()));
    }

    @GET
    @Path("/artifact-reconciliation/runs")
    @Operation(summary = "List reconciliation runs for the authenticated provider tenant")
    public Uni<ReconciliationRunsResponse> listReconciliationRuns(
            @QueryParam("page") @DefaultValue("0") int page,
            @QueryParam("size") @DefaultValue("25") int size) {
        validateReconciliationPage(page, size);
        var context = executionContexts.current();
        var tenant = context.requireTenant();
        return catalogAuthorization.requireCanRead(context, tenant)
                .chain(() -> reconciliationLedger.listRuns(tenant, page, size))
                .map(result -> new ReconciliationRunsResponse(result.items(), result.total(), result.page(), result.size()));
    }


    @GET
    @Path("/artifact-reconciliation/runs/{runId}")
    @Operation(summary = "Get a reconciliation run for the authenticated provider tenant")
    public Uni<ArtifactReconciliationLedger.RunSnapshot> getReconciliationRun(@PathParam("runId") UUID runId) {
        var context = executionContexts.current();
        var tenant = context.requireTenant();
        return catalogAuthorization.requireCanRead(context, tenant)
                .chain(() -> reconciliationLedger.find(tenant, runId));
    }

    @GET
    @Path("/artifact-reconciliation/runs/{runId}/findings")
    @Operation(summary = "List findings observed by a reconciliation run")
    public Uni<ReconciliationFindingsResponse> listReconciliationFindings(
            @PathParam("runId") UUID runId,
            @QueryParam("state") String state,
            @QueryParam("page") @DefaultValue("0") int page,
            @QueryParam("size") @DefaultValue("25") int size) {
        validateReconciliationPage(page, size);
        if (state != null && !List.of("OPEN", "ACKNOWLEDGED", "RESOLVED", "FALSE_POSITIVE").contains(state))
            throw new BadRequestException("state must be OPEN, ACKNOWLEDGED, RESOLVED or FALSE_POSITIVE");
        var context = executionContexts.current();
        var tenant = context.requireTenant();
        return catalogAuthorization.requireCanRead(context, tenant)
                .chain(() -> reconciliationLedger.find(tenant, runId))
                .chain(() -> reconciliationLedger.listFindings(tenant, runId, state, page, size))
                .map(result -> new ReconciliationFindingsResponse(result.items(), result.total(), result.page(), result.size()));
    }

    @POST
    @Path("/artifact-reconciliation/findings/{findingId}/acknowledge")
    @Operation(summary = "Acknowledge a reconciliation finding with verified actor attribution")
    public Uni<Response> acknowledgeReconciliationFinding(@PathParam("findingId") UUID findingId,
                                                           @Valid FindingDispositionRequest request) {
        return updateReconciliationFinding(findingId, FindingDisposition.ACKNOWLEDGED, request);
    }

    @POST
    @Path("/artifact-reconciliation/findings/{findingId}/resolve")
    @Operation(summary = "Resolve a reconciliation finding with verified actor attribution")
    public Uni<Response> resolveReconciliationFinding(@PathParam("findingId") UUID findingId,
                                                       @Valid FindingDispositionRequest request) {
        return updateReconciliationFinding(findingId, FindingDisposition.RESOLVED, request);
    }

    @POST
    @Path("/artifact-reconciliation/findings/{findingId}/false-positive")
    @Operation(summary = "Mark a reconciliation finding as a false positive with verified actor attribution")
    public Uni<Response> markReconciliationFindingFalsePositive(@PathParam("findingId") UUID findingId,
                                                                 @Valid FindingDispositionRequest request) {
        return updateReconciliationFinding(findingId, FindingDisposition.FALSE_POSITIVE, request);
    }


    private static void validateReconciliationPage(int page, int size) {
        if (page < 0 || size < 1 || size > 100)
            throw new BadRequestException("page must be non-negative and size must be between 1 and 100");
    }

    private Uni<Response> updateReconciliationFinding(UUID findingId, FindingDisposition disposition,
                                                       FindingDispositionRequest request) {
        var context = executionContexts.current();
        var tenant = context.requireTenant();
        String actor = context.actorId().value();
        if ("anonymous".equals(actor)) throw new BadRequestException("A verified actor is required");
        return catalogAuthorization.requireCanManage(context, tenant)
                .chain(() -> reconciliationLedger.updateFindingDisposition(tenant, findingId, disposition,
                        actor, request.reason(), context.now()))
                .replaceWith(Response.noContent().build());
    }

    @POST
    @Path("/{productId}/versions/{version}/retire")
    @Operation(summary = "Retire a deprecated API version")
    public Uni<Response> retire(@PathParam("productId") UUID productId, @PathParam("version") String version) {
        return retireVersion.handle(new RetireApiVersionCommand(productId.toString(), version))
                .replaceWith(Response.noContent().build());
    }
}
