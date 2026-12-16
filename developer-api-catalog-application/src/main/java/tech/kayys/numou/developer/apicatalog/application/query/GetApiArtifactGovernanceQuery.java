package tech.kayys.numou.developer.apicatalog.application.query;

import tech.kayys.numou.foundation.application.query.Query;
import java.util.UUID;

public record GetApiArtifactGovernanceQuery(UUID productId, String version) implements Query { }
