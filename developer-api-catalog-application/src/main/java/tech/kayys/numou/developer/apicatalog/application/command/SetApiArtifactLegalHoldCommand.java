package tech.kayys.numou.developer.apicatalog.application.command;

import tech.kayys.numou.foundation.application.command.Command;
import java.util.UUID;

public record SetApiArtifactLegalHoldCommand(UUID productId, String version, boolean held, String reason)
        implements Command { }
