package tech.kayys.numou.developer.apicatalog.application.reconciliation;

import io.smallrye.mutiny.Uni;
import io.smallrye.mutiny.subscription.UniEmitter;
import tech.kayys.numou.foundation.domain.tenant.TenantId;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Objects;
import java.util.Set;

/**
 * Process-local, bounded and fair dispatcher for host-authorized tenant reconciliation work.
 *
 * <p>The host submits a tenant only after resolving its trusted execution context. One dispatch
 * per tenant may be queued or active at a time; tenants are started in FIFO round-robin order,
 * and a slow tenant cannot occupy more than one concurrency slot. This class does not discover
 * tenants, create execution contexts, own an executor, or claim a cluster-wide concurrency cap.</p>
 */
public final class TenantReconciliationDispatchCoordinator {
    @FunctionalInterface
    public interface TenantDispatch {
        Uni<ArtifactReconciliationScheduler.DispatchResult> dispatch(TenantId tenant);
    }

    private record Ticket(TenantId tenant, TenantDispatch dispatch,
                          UniEmitter<? super ArtifactReconciliationScheduler.DispatchResult> emitter) { }

    private final Object lock = new Object();
    private final int maxConcurrentTenants;
    private final int maxPendingTenants;
    private final LinkedHashMap<TenantId, Ticket> pending = new LinkedHashMap<>();
    private final Set<TenantId> active = new HashSet<>();
    private final List<UniEmitter<? super Void>> drainWaiters = new ArrayList<>();
    private boolean accepting = true;
    private boolean pumping;

    public TenantReconciliationDispatchCoordinator(int maxConcurrentTenants, int maxPendingTenants) {
        if (maxConcurrentTenants < 1 || maxConcurrentTenants > 256
                || maxPendingTenants < 1 || maxPendingTenants > 10_000) {
            throw new IllegalArgumentException("Invalid tenant dispatch coordinator limits");
        }
        this.maxConcurrentTenants = maxConcurrentTenants;
        this.maxPendingTenants = maxPendingTenants;
    }

    /**
     * Submit one authorized tenant dispatch. Duplicate submissions for a tenant are rejected
     * rather than accumulated; callers may poll again after the current invocation completes.
     */
    public Uni<ArtifactReconciliationScheduler.DispatchResult> submit(
            TenantId tenant, TenantDispatch dispatch) {
        Objects.requireNonNull(tenant, "tenant");
        Objects.requireNonNull(dispatch, "dispatch");
        return Uni.createFrom().emitter(emitter -> {
            boolean rejected = false;
            synchronized (lock) {
                if (!accepting) {
                    rejected = true;
                } else if (active.contains(tenant) || pending.containsKey(tenant)) {
                    emitter.fail(new IllegalStateException("A reconciliation dispatch is already queued or active for this tenant"));
                    return;
                } else if (pending.size() >= maxPendingTenants) {
                    emitter.fail(new DispatchBackpressureException("Tenant reconciliation dispatch queue is full"));
                    return;
                } else {
                    pending.put(tenant, new Ticket(tenant, dispatch, emitter));
                }
            }
            if (rejected) {
                emitter.fail(new IllegalStateException("Tenant reconciliation dispatcher is stopping"));
            } else {
                startReady();
            }
        });
    }

    /** Stop accepting new work while allowing queued and active tenant dispatches to finish. */
    public void stopAccepting() {
        synchronized (lock) {
            accepting = false;
        }
        completeDrainWaitersIfReady();
    }

    /** Completes after stopAccepting() and after all accepted tenant work has drained. */
    public Uni<Void> drained() {
        return Uni.createFrom().emitter(emitter -> {
            synchronized (lock) {
                if (accepting) {
                    emitter.fail(new IllegalStateException("Call stopAccepting before awaiting dispatcher drain"));
                    return;
                }
                if (pending.isEmpty() && active.isEmpty()) {
                    emitter.complete(null);
                } else {
                    drainWaiters.add(emitter);
                }
            }
        });
    }

    public int activeTenantCount() {
        synchronized (lock) {
            return active.size();
        }
    }

    public int pendingTenantCount() {
        synchronized (lock) {
            return pending.size();
        }
    }

    public boolean isAccepting() {
        synchronized (lock) {
            return accepting;
        }
    }

    private void startReady() {
        List<Ticket> starts = new ArrayList<>();
        synchronized (lock) {
            // Prevent a synchronously completed Uni from recursively pumping the queue while
            // this batch is still being launched; otherwise later tickets can overtake peers.
            if (pumping) return;
            pumping = true;
            while (active.size() < maxConcurrentTenants && !pending.isEmpty()) {
                var iterator = pending.entrySet().iterator();
                var entry = iterator.next();
                Ticket ticket = entry.getValue();
                iterator.remove();
                active.add(ticket.tenant());
                starts.add(ticket);
            }
        }
        try {
            starts.forEach(this::start);
        } finally {
            synchronized (lock) {
                pumping = false;
            }
        }
        boolean more;
        synchronized (lock) {
            more = active.size() < maxConcurrentTenants && !pending.isEmpty();
        }
        if (more) startReady();
    }

    private void start(Ticket ticket) {
        try {
            Uni<ArtifactReconciliationScheduler.DispatchResult> work =
                    Objects.requireNonNull(ticket.dispatch().dispatch(ticket.tenant()),
                            "tenant dispatch returned null");
            work.subscribe().with(
                    result -> finish(ticket, result, null),
                    failure -> finish(ticket, null, failure));
        } catch (Throwable failure) {
            finish(ticket, null, failure);
        }
    }

    private void finish(Ticket ticket, ArtifactReconciliationScheduler.DispatchResult result,
                        Throwable failure) {
        synchronized (lock) {
            active.remove(ticket.tenant());
        }
        if (failure == null) {
            ticket.emitter().complete(result);
        } else {
            ticket.emitter().fail(failure);
        }
        startReady();
        completeDrainWaitersIfReady();
    }

    private void completeDrainWaitersIfReady() {
        List<UniEmitter<? super Void>> ready;
        synchronized (lock) {
            if (accepting || !pending.isEmpty() || !active.isEmpty() || drainWaiters.isEmpty()) {
                return;
            }
            ready = List.copyOf(drainWaiters);
            drainWaiters.clear();
        }
        ready.forEach(emitter -> emitter.complete(null));
    }

    public static final class DispatchBackpressureException extends RuntimeException {
        public DispatchBackpressureException(String message) {
            super(message);
        }
    }
}
