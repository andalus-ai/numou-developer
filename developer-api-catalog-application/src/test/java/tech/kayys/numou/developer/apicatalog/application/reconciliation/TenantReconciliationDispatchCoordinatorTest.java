package tech.kayys.numou.developer.apicatalog.application.reconciliation;

import io.smallrye.mutiny.Uni;
import org.junit.jupiter.api.Test;
import tech.kayys.numou.foundation.domain.tenant.TenantId;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

class TenantReconciliationDispatchCoordinatorTest {
    private static ArtifactReconciliationScheduler.DispatchResult result() {
        return new ArtifactReconciliationScheduler.DispatchResult(0, 0, 0, List.of());
    }

    @Test
    void dispatchesTenantsInFifoOrderWithinGlobalConcurrencyBound() {
        var coordinator = new TenantReconciliationDispatchCoordinator(2, 4);
        TenantId first = TenantId.generate();
        TenantId second = TenantId.generate();
        TenantId third = TenantId.generate();
        var started = new ArrayList<TenantId>();
        var firstGate = new CompletableFuture<ArtifactReconciliationScheduler.DispatchResult>();
        var secondGate = new CompletableFuture<ArtifactReconciliationScheduler.DispatchResult>();
        var thirdGate = new CompletableFuture<ArtifactReconciliationScheduler.DispatchResult>();
        AtomicInteger completed = new AtomicInteger();

        coordinator.submit(first, tenant -> {
            started.add(tenant);
            return Uni.createFrom().completionStage(firstGate);
        }).subscribe().with(ignored -> completed.incrementAndGet());
        coordinator.submit(second, tenant -> {
            started.add(tenant);
            return Uni.createFrom().completionStage(secondGate);
        }).subscribe().with(ignored -> completed.incrementAndGet());
        coordinator.submit(third, tenant -> {
            started.add(tenant);
            return Uni.createFrom().completionStage(thirdGate);
        }).subscribe().with(ignored -> completed.incrementAndGet());

        assertThat(started).containsExactly(first, second);
        assertThat(coordinator.activeTenantCount()).isEqualTo(2);
        assertThat(coordinator.pendingTenantCount()).isEqualTo(1);

        secondGate.complete(result());
        assertThat(started).containsExactly(first, second, third);
        assertThat(coordinator.activeTenantCount()).isEqualTo(2);
        firstGate.complete(result());
        thirdGate.complete(result());

        assertThat(completed).hasValue(3);
        assertThat(coordinator.activeTenantCount()).isZero();
        assertThat(coordinator.pendingTenantCount()).isZero();
    }

    @Test
    void synchronousCompletionsCannotLetLaterTenantsOvertakeQueuedPeers() {
        var coordinator = new TenantReconciliationDispatchCoordinator(2, 4);
        TenantId first = TenantId.generate();
        TenantId second = TenantId.generate();
        TenantId third = TenantId.generate();
        TenantId fourth = TenantId.generate();
        var started = new ArrayList<TenantId>();

        coordinator.submit(first, tenant -> {
            started.add(tenant);
            return Uni.createFrom().item(result());
        }).subscribe().with(ignored -> { });
        coordinator.submit(second, tenant -> {
            started.add(tenant);
            return Uni.createFrom().item(result());
        }).subscribe().with(ignored -> { });
        coordinator.submit(third, tenant -> {
            started.add(tenant);
            return Uni.createFrom().item(result());
        }).subscribe().with(ignored -> { });
        coordinator.submit(fourth, tenant -> {
            started.add(tenant);
            return Uni.createFrom().item(result());
        }).subscribe().with(ignored -> { });

        assertThat(started).containsExactly(first, second, third, fourth);
        assertThat(coordinator.activeTenantCount()).isZero();
        assertThat(coordinator.pendingTenantCount()).isZero();
    }

    @Test
    void rejectsDuplicateTenantAndAppliesBoundedQueueBackpressure() {
        var coordinator = new TenantReconciliationDispatchCoordinator(1, 1);
        TenantId first = TenantId.generate();
        TenantId second = TenantId.generate();
        TenantId third = TenantId.generate();
        var gate = new CompletableFuture<ArtifactReconciliationScheduler.DispatchResult>();

        coordinator.submit(first, tenant -> Uni.createFrom().completionStage(gate))
                .subscribe().with(ignored -> { });
        var duplicate = coordinator.submit(first, tenant -> Uni.createFrom().item(result()))
                .onFailure().recoverWithItem(failure -> null).await().indefinitely();
        assertThat(duplicate).isNull();

        coordinator.submit(second, tenant -> Uni.createFrom().item(result()))
                .subscribe().with(ignored -> { });
        assertThat(coordinator.pendingTenantCount()).isEqualTo(1);

        var rejected = coordinator.submit(third, tenant -> Uni.createFrom().item(result()))
                .onFailure().recoverWithItem(failure -> {
                    assertThat(failure).isInstanceOf(TenantReconciliationDispatchCoordinator.DispatchBackpressureException.class);
                    return null;
                }).await().indefinitely();
        assertThat(rejected).isNull();
        gate.complete(result());
    }

    @Test
    void stopAcceptingDrainsAcceptedWorkBeforeCompleting() {
        var coordinator = new TenantReconciliationDispatchCoordinator(1, 2);
        TenantId first = TenantId.generate();
        TenantId second = TenantId.generate();
        var firstGate = new CompletableFuture<ArtifactReconciliationScheduler.DispatchResult>();
        var secondGate = new CompletableFuture<ArtifactReconciliationScheduler.DispatchResult>();

        coordinator.submit(first, tenant -> Uni.createFrom().completionStage(firstGate))
                .subscribe().with(ignored -> { });
        coordinator.submit(second, tenant -> Uni.createFrom().completionStage(secondGate))
                .subscribe().with(ignored -> { });
        coordinator.stopAccepting();

        var drained = new CompletableFuture<Void>();
        coordinator.drained().subscribe().with(ignored -> drained.complete(null), drained::completeExceptionally);
        assertThat(drained.isDone()).isFalse();

        firstGate.complete(result());
        assertThat(coordinator.activeTenantCount()).isEqualTo(1);
        secondGate.complete(result());
        assertThat(drained.isDone()).isTrue();
        assertThat(coordinator.isAccepting()).isFalse();
        assertThat(coordinator.pendingTenantCount()).isZero();
    }
}
