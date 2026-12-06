package io.github.rawwise.backend.server.txn;

import io.github.rawwise.backend.routing.AuthoritativeRouteVersion;
import io.github.rawwise.txn.BatchShardIdentity;
import java.util.Map;

public record BatchHandle(
        String batchId,
        String tableId,
        int expectedShardCount,
        Map<Integer, String> shardAssignments,
        long createdAtMs,
        Map<Integer, Long> routingEpochs,
        AuthoritativeRouteVersion routeVersion) {

    public BatchHandle(
            String batchId,
            String tableId,
            int expectedShardCount,
            Map<Integer, String> shardAssignments,
            long createdAtMs,
            Map<Integer, Long> routingEpochs) {
        this(
                batchId,
                tableId,
                expectedShardCount,
                shardAssignments,
                createdAtMs,
                routingEpochs,
                null);
    }

    public BatchShardIdentity stageIdentity(int shardId) {
        var identity =
                BatchShardIdentity.newBuilder()
                        .setTableId(tableId)
                        .setBatchId(batchId)
                        .setShardId(shardId)
                        .setRoutingEpoch(routingEpochs.get(shardId));
        if (routeVersion != null)
            identity.setRoutingGeneration(routeVersion.generation().toString());
        return identity.build();
    }

    public BatchHandle(
            String batchId,
            String tableId,
            int expectedShardCount,
            Map<Integer, String> shardAssignments,
            long createdAtMs) {
        this(batchId, tableId, expectedShardCount, shardAssignments, createdAtMs, Map.of());
    }

    public BatchHandle {
        routingEpochs = Map.copyOf(routingEpochs);
        if (batchId == null || batchId.isBlank()) {
            throw new IllegalArgumentException("batchId must not be blank");
        }
        if (tableId == null || tableId.isBlank()) {
            throw new IllegalArgumentException("tableId must not be blank");
        }
        if (expectedShardCount < 1) {
            throw new IllegalArgumentException(
                    "expectedShardCount must be >= 1, got: " + expectedShardCount);
        }
        if (shardAssignments == null) {
            shardAssignments = Map.of();
        }
        shardAssignments = Map.copyOf(shardAssignments);
    }
}
