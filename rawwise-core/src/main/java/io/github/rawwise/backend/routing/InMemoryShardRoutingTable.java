package io.github.rawwise.backend.routing;

import io.github.rawwise.metastore.Metastore;
import io.github.rawwise.metastore.Precondition;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.locks.ReentrantReadWriteLock;

public final class InMemoryShardRoutingTable implements ShardRoutingTable {
    private final Map<ShardId, ShardLookupResult> routings = new LinkedHashMap<>();
    private final Map<ShardId, NodeSlot> preferredSlots = new LinkedHashMap<>();
    private final Map<ShardId, RoutingEpoch> maxEpochs = new LinkedHashMap<>();
    private final Map<String, ExecutorRegistration> executorToSlot = new LinkedHashMap<>();
    private final Map<NodeSlot, String> slotToExecutor = new LinkedHashMap<>();

    private final ReentrantReadWriteLock lock = new ReentrantReadWriteLock();
    private final ReentrantReadWriteLock.ReadLock readLock = lock.readLock();
    private final ReentrantReadWriteLock.WriteLock writeLock = lock.writeLock();

    private final Metastore authority;
    private AuthoritativeRouteVersion version;

    public InMemoryShardRoutingTable() {
        this(null, null);
    }

    private InMemoryShardRoutingTable(Metastore authority, AuthoritativeRouteVersion version) {
        this.authority = authority;
        this.version = version;
    }

    /** A null predecessor claims a new authority; takeover requires the exact prior version. */
    public static InMemoryShardRoutingTable claim(
            Metastore metastore, AuthoritativeRouteVersion predecessor) throws IOException {
        var candidate = new AuthoritativeRouteVersion(java.util.UUID.randomUUID(), 0);
        Precondition condition =
                predecessor == null
                        ? new Precondition.NotExists(AuthoritativeRouteVersion.key())
                        : predecessor.condition();
        boolean claimed;
        try {
            claimed = metastore.compareAndSwap(List.of(condition), List.of(candidate.mutation()));
        } catch (IOException failure) {
            try {
                claimed =
                        metastore
                                .get(AuthoritativeRouteVersion.key())
                                .filter(bytes -> java.util.Arrays.equals(bytes, candidate.bytes()))
                                .isPresent();
            } catch (IOException readFailure) {
                failure.addSuppressed(readFailure);
                throw failure;
            }
            if (!claimed) throw failure;
        }
        if (!claimed) throw new IllegalStateException("Route authority already changed");
        return new InMemoryShardRoutingTable(metastore, candidate);
    }

    boolean usesAuthority(Metastore metastore) {
        return authority != null && authority == metastore;
    }

    boolean hasAuthority() {
        return authority != null;
    }

    public record VersionedRoutes(
            AuthoritativeRouteVersion version, Map<ShardId, ShardLookupResult> routes) {}

    VersionedRoutes versionedRoutes(Set<ShardId> shardIds) {
        readLock.lock();
        try {
            if (version == null) throw new IllegalStateException("Route authority is unavailable");
            return new VersionedRoutes(version, Map.copyOf(lookupBatch(shardIds)));
        } finally {
            readLock.unlock();
        }
    }

    private void advanceVersion() {
        if (authority == null) return;
        if (version == null) throw new IllegalStateException("Route authority is unavailable");
        var current = version;
        var candidate = current.next();
        // Fail closed, even if the server goes on to apply the timed-out CAS.
        version = null;
        try {
            if (!authority.compareAndSwap(
                    List.of(current.condition()), List.of(candidate.mutation()))) {
                throw new IllegalStateException("Route authority changed");
            }
            version = candidate;
        } catch (IOException e) {
            throw new IllegalStateException("Route version update outcome is unknown", e);
        }
    }

    // The publication must complete synchronously without calling back into route mutations.
    boolean publishUnderAssignments(List<ShardAssignment> expected, Callable<Boolean> publication)
            throws Exception {
        readLock.lock();
        try {
            for (ShardAssignment assignment : expected) {
                ShardLookupResult current = routings.get(assignment.shardId());
                if (current == null
                        || !current.assigned()
                        || !assignment.equals(current.assignment())) {
                    throw new IllegalStateException(
                            "Batch shard routing changed: " + assignment.shardId());
                }
            }
            return publication.call();
        } finally {
            readLock.unlock();
        }
    }

    @Override
    public ShardLookupResult lookup(ShardId shardId) {
        Objects.requireNonNull(shardId, "shardId must not be null");
        readLock.lock();
        try {
            return routings.getOrDefault(shardId, ShardLookupResult.unassigned(shardId));
        } finally {
            readLock.unlock();
        }
    }

    @Override
    public Map<ShardId, ShardLookupResult> lookupBatch(Set<ShardId> shardIds) {
        validateShardIds(shardIds);
        readLock.lock();
        try {
            Map<ShardId, ShardLookupResult> result = new LinkedHashMap<>();
            for (ShardId shardId : shardIds) {
                result.put(
                        shardId,
                        routings.getOrDefault(shardId, ShardLookupResult.unassigned(shardId)));
            }
            return result;
        } finally {
            readLock.unlock();
        }
    }

    @Override
    public void registerExecutor(String executorId, NodeSlot nodeSlot) {
        validateExecutorId(executorId);
        Objects.requireNonNull(nodeSlot, "nodeSlot must not be null");
        writeLock.lock();
        try {
            ExecutorRegistration oldRegistration = executorToSlot.get(executorId);
            if (oldRegistration != null && !oldRegistration.nodeSlot().equals(nodeSlot)) {
                throw new IllegalStateException(
                        "Executor "
                                + executorId
                                + " is already registered on "
                                + oldRegistration.nodeSlot());
            }
            String previousExecutor = slotToExecutor.get(nodeSlot);
            if (previousExecutor != null && !previousExecutor.equals(executorId)) {
                throw new IllegalStateException(
                        "Slot " + nodeSlot + " is already owned by " + previousExecutor);
            }
            boolean ready = oldRegistration != null && oldRegistration.ready();
            executorToSlot.put(
                    executorId,
                    new ExecutorRegistration(nodeSlot, ready, System.currentTimeMillis()));
            slotToExecutor.put(nodeSlot, executorId);
        } finally {
            writeLock.unlock();
        }
    }

    @Override
    public void markExecutorReady(String executorId) {
        validateExecutorId(executorId);
        writeLock.lock();
        try {
            ExecutorRegistration registration = executorToSlot.get(executorId);
            if (registration == null) {
                throw new IllegalStateException("Executor is not registered: " + executorId);
            }
            if (registration.ready()) {
                return;
            }
            var ready = new LinkedHashMap<ShardId, ShardLookupResult>();
            routings.forEach(
                    (shardId, routing) -> {
                        var assignment = routing.assignment();
                        if (routing.status() == RoutingStatus.PENDING_READY
                                && assignment != null
                                && assignment.executorId().equals(executorId)) {
                            ready.put(shardId, ShardLookupResult.assigned(assignment));
                        }
                    });
            advanceVersion();
            executorToSlot.put(executorId, registration.asReady());
            routings.putAll(ready);
        } finally {
            writeLock.unlock();
        }
    }

    @Override
    public void unregisterExecutorAndReassign(String executorId) {
        unregisterExecutorAndCollectAssignments(executorId);
    }

    @Override
    public List<ShardAssignment> unregisterExecutorAndCollectAssignments(String executorId) {
        validateExecutorId(executorId);
        writeLock.lock();
        try {
            if (!executorToSlot.containsKey(executorId)) {
                return List.of();
            }

            List<ShardAssignment> collectedAssignments =
                    routings.values().stream()
                            .map(ShardLookupResult::assignment)
                            .filter(Objects::nonNull)
                            .filter(assignment -> assignment.executorId().equals(executorId))
                            .toList();

            var liveSlots = new LinkedHashMap<>(slotToExecutor);
            liveSlots.remove(executorToSlot.get(executorId).nodeSlot());
            var changes =
                    collectedAssignments.stream()
                            .map(
                                    assignment ->
                                            planReassignment(assignment.shardId(), true, liveSlots))
                            .toList();
            advanceVersion();
            removeExecutorMapping(executorId);
            changes.forEach(this::applyReassignment);

            return collectedAssignments;
        } finally {
            writeLock.unlock();
        }
    }

    @Override
    public void assignShard(ShardAssignment assignment) {
        Objects.requireNonNull(assignment, "assignment must not be null");
        writeLock.lock();
        try {
            validateExecutorPlacement(assignment.executorId(), assignment.nodeSlot());
            RoutingEpoch maxEpoch = maxEpochs.get(assignment.shardId());
            if (maxEpoch != null && assignment.epoch().compareTo(maxEpoch) <= 0) {
                throw new IllegalStateException(
                        "Assignment epoch must advance for shard " + assignment.shardId());
            }
            var resolved = resolveLookupResult(assignment);
            advanceVersion();
            preferredSlots.put(assignment.shardId(), assignment.nodeSlot());
            maxEpochs.put(assignment.shardId(), assignment.epoch());
            routings.put(assignment.shardId(), resolved);
        } finally {
            writeLock.unlock();
        }
    }

    @Override
    public void reassignShard(ShardId shardId) {
        Objects.requireNonNull(shardId, "shardId must not be null");
        writeLock.lock();
        try {
            reassignShardUnderWriteLock(shardId, false);
        } finally {
            writeLock.unlock();
        }
    }

    @Override
    public void reassignShardForRecovery(ShardId shardId) {
        Objects.requireNonNull(shardId, "shardId must not be null");
        writeLock.lock();
        try {
            reassignShardUnderWriteLock(shardId, true);
        } finally {
            writeLock.unlock();
        }
    }

    @Override
    public Collection<ShardAssignment> assignments() {
        readLock.lock();
        try {
            return routings.values().stream()
                    .map(ShardLookupResult::assignment)
                    .filter(Objects::nonNull)
                    .toList();
        } finally {
            readLock.unlock();
        }
    }

    @Override
    public Collection<ShardLookupResult> routings() {
        readLock.lock();
        try {
            return List.copyOf(routings.values());
        } finally {
            readLock.unlock();
        }
    }

    @Override
    public java.util.Set<String> registeredExecutors() {
        return java.util.Collections.unmodifiableSet(executorToSlot.keySet());
    }

    @Override
    public long getLastHeartbeatMs(String executorId) {
        ExecutorRegistration reg = executorToSlot.get(executorId);
        return reg != null ? reg.lastHeartbeatMs() : 0L;
    }

    public Optional<NodeSlot> nodeSlotOf(String executorId) {
        validateExecutorId(executorId);
        readLock.lock();
        try {
            ExecutorRegistration registration = executorToSlot.get(executorId);
            return registration == null ? Optional.empty() : Optional.of(registration.nodeSlot());
        } finally {
            readLock.unlock();
        }
    }

    @Override
    public Optional<NodeSlot> preferredSlotOf(ShardId shardId) {
        Objects.requireNonNull(shardId, "shardId must not be null");
        readLock.lock();
        try {
            return Optional.ofNullable(preferredSlots.get(shardId));
        } finally {
            readLock.unlock();
        }
    }

    public boolean clearRecoveringFlag(
            ShardId shardId, RoutingEpoch expectedEpoch, Runnable onCleared) {
        Objects.requireNonNull(shardId, "shardId must not be null");
        Objects.requireNonNull(expectedEpoch, "expectedEpoch must not be null");
        writeLock.lock();
        try {
            ShardLookupResult current = routings.get(shardId);
            if (current == null || current.status() != RoutingStatus.RECOVERING) {
                return false;
            }
            ShardAssignment assignment = current.assignment();
            if (assignment == null) {
                return false;
            }
            if (!assignment.epoch().equals(expectedEpoch)) {
                return false;
            }
            ShardAssignment cleared =
                    new ShardAssignment(
                            assignment.shardId(),
                            assignment.nodeSlot(),
                            assignment.executorId(),
                            assignment.epoch(),
                            false);
            ShardLookupResult resolved =
                    isExecutorReady(assignment.executorId())
                            ? ShardLookupResult.assigned(cleared)
                            : ShardLookupResult.pendingReady(cleared);
            advanceVersion();
            routings.put(shardId, resolved);
            if (onCleared != null) {
                onCleared.run();
            }
            return true;
        } finally {
            writeLock.unlock();
        }
    }

    private void validateExecutorPlacement(String executorId, NodeSlot nodeSlot) {
        ExecutorRegistration registration = executorToSlot.get(executorId);
        if (registration == null) {
            throw new IllegalStateException("Executor is not registered: " + executorId);
        }
        NodeSlot registeredSlot = registration.nodeSlot();
        if (!registeredSlot.equals(nodeSlot)) {
            throw new IllegalStateException(
                    "Executor "
                            + executorId
                            + " is registered on "
                            + registeredSlot
                            + ", not "
                            + nodeSlot);
        }
        String currentExecutor = slotToExecutor.get(nodeSlot);
        if (!executorId.equals(currentExecutor)) {
            throw new IllegalStateException(
                    "Slot "
                            + nodeSlot
                            + " is currently owned by "
                            + currentExecutor
                            + ", not "
                            + executorId);
        }
    }

    private NodeSlot selectFallbackSlot(ShardId shardId, Set<NodeSlot> slots) {
        List<NodeSlot> liveSlots = new ArrayList<>(slots);
        liveSlots.sort(Comparator.naturalOrder());
        int index = Math.floorMod(shardId.value(), liveSlots.size());
        return liveSlots.get(index);
    }

    private void removeExecutorMapping(String executorId) {
        ExecutorRegistration registration = executorToSlot.remove(executorId);
        if (registration != null) {
            NodeSlot slot = registration.nodeSlot();
            String current = slotToExecutor.get(slot);
            if (executorId.equals(current)) {
                slotToExecutor.remove(slot);
            }
        }
    }

    private record Reassignment(ShardLookupResult routing, NodeSlot preferred) {}

    private void reassignShardUnderWriteLock(ShardId shardId, boolean recovering) {
        var change = planReassignment(shardId, recovering, slotToExecutor);
        advanceVersion();
        applyReassignment(change);
    }

    private Reassignment planReassignment(
            ShardId shardId, boolean recovering, Map<NodeSlot, String> liveSlots) {
        var current = routings.get(shardId);
        NodeSlot preferred = preferredSlots.get(shardId);
        if (preferred == null && current != null && current.assignment() != null) {
            preferred = current.assignment().nodeSlot();
        }
        if (liveSlots.isEmpty()) {
            return new Reassignment(ShardLookupResult.reassigning(shardId), preferred);
        }
        NodeSlot target =
                preferred != null && liveSlots.containsKey(preferred)
                        ? preferred
                        : selectFallbackSlot(shardId, liveSlots.keySet());
        var maxEpoch = maxEpochs.get(shardId);
        var nextEpoch = maxEpoch == null ? RoutingEpoch.initial() : maxEpoch.next();
        var assignment =
                new ShardAssignment(shardId, target, liveSlots.get(target), nextEpoch, recovering);
        return new Reassignment(
                resolveLookupResult(assignment), preferred == null ? target : preferred);
    }

    private void applyReassignment(Reassignment change) {
        var routing = change.routing();
        var shard = routing.shardId();
        if (change.preferred() != null) preferredSlots.put(shard, change.preferred());
        if (routing.assignment() != null) maxEpochs.put(shard, routing.assignment().epoch());
        routings.put(shard, routing);
    }

    private ShardLookupResult resolveLookupResult(ShardAssignment assignment) {
        if (assignment.recovering()) {
            return ShardLookupResult.recovering(assignment);
        }
        return isExecutorReady(assignment.executorId())
                ? ShardLookupResult.assigned(assignment)
                : ShardLookupResult.pendingReady(assignment);
    }

    private boolean isExecutorReady(String executorId) {
        ExecutorRegistration registration = executorToSlot.get(executorId);
        return registration != null && registration.ready();
    }

    private static void validateExecutorId(String executorId) {
        if (executorId == null || executorId.isBlank()) {
            throw new IllegalArgumentException("executorId must not be blank");
        }
    }

    private static void validateShardIds(Set<ShardId> shardIds) {
        if (shardIds == null) {
            throw new IllegalArgumentException("shardIds must not be null");
        }
        if (shardIds.stream().anyMatch(Objects::isNull)) {
            throw new IllegalArgumentException("shardIds must not contain null");
        }
    }

    private record ExecutorRegistration(NodeSlot nodeSlot, boolean ready, long lastHeartbeatMs) {
        private ExecutorRegistration {
            Objects.requireNonNull(nodeSlot, "nodeSlot must not be null");
        }

        private ExecutorRegistration asReady() {
            return new ExecutorRegistration(nodeSlot, true, lastHeartbeatMs);
        }
    }
}
