package tech.kayys.numou.developer.apicatalog.application.command;

import tech.kayys.numou.foundation.application.command.Command;
import java.time.Instant;
import java.util.UUID;

public record ExtendApiArtifactRetentionCommand(UUID productId, String version, Instant retentionUntil,
                                                 String reason) implements Command { }
