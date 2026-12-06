package io.github.rawwise.engine.storage;

import io.github.rawwise.engine.storage.ingestion.IngestionDataSink;
import io.github.rawwise.engine.storage.ingestion.IngestionWriteOperations;
import io.github.rawwise.engine.storage.ingestion.SinkFatalException;
import io.github.rawwise.engine.storage.ingestion.SinkRetryableException;
import io.github.rawwise.engine.storage.table.TableStore;
import io.github.rawwise.engine.txn.ingest.GlobalCommitMarker;
import io.github.rawwise.engine.txn.ingest.MarkerState;
import io.github.rawwise.engine.txn.ingest.ShardStatus;
import io.github.rawwise.txn.BatchShardIdentity;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import lombok.extern.slf4j.Slf4j;

@Slf4j
public class DynamicMmapStoreLmdbOps implements IngestionWriteOperations {

    public static byte[] stageShard(
            TableStore table,
            String instanceId,
            List<byte[]> keys,
            List<byte[]> values,
            byte[] receipt,
            Runnable syncWal) {
        synchronized (table) {
            byte[] existing = queryShard(table, instanceId);
            if (existing != null) return existing;
            LmdbInstance writable = table.getCurrentWritableInstance();
            if (writable == null) throw new IllegalStateException("No writable table instance");
            var dir = writable.path().getParent().resolve(".batch-staging");
            syncWal.run();
            var pending = new LmdbInstance(instanceId, dir, writable.maxBytes());
            boolean registered = false;
            try {
                if (!pending.batchPut(keys, values, receipt).isAllSuccess()) {
                    throw new IllegalStateException("Unable to write staged shard " + instanceId);
                }
                pending.syncBatchShard();
                table.addPendingInstance(pending);
                registered = true;
                return receipt;
            } finally {
                if (!registered) pending.close();
            }
        }
    }

    public static byte[] queryShard(TableStore table, String instanceId) {
        if (!instanceId.matches("batch-shard-[0-9a-f]{64}")) {
            throw new IllegalArgumentException("Not a batch shard reference");
        }
        synchronized (table) {
            var pending = table.getPendingInstance(instanceId);
            if (pending != null) return pending.batchShardReceipt();
            var writable = table.getCurrentWritableInstance();
            if (writable == null) throw new IllegalStateException("No writable table instance");
            var dir = writable.path().getParent().resolve(".batch-staging");
            if (!java.nio.file.Files.isRegularFile(dir.resolve(instanceId).resolve("data.mdb"))) {
                return null;
            }
            pending = new LmdbInstance(instanceId, dir, writable.maxBytes());
            boolean registered = false;
            try {
                byte[] receipt = pending.batchShardReceipt();
                if (receipt != null) {
                    // A previous destroy attempt may have left the lock file and a read-only LMDB.
                    if (!pending.isReadOnly()) pending.syncBatchShard();
                    table.addPendingInstance(pending);
                    registered = true;
                }
                return receipt;
            } finally {
                if (!registered) pending.close();
            }
        }
    }

    public static String batchShardInstanceId(io.github.rawwise.txn.BatchShardIdentity identity) {
        var canonical =
                identity.toBuilder()
                        .setUnknownFields(com.google.protobuf.UnknownFieldSet.getDefaultInstance())
                        .build();
        try {
            return TableStore.batchShardInstanceId(
                    java.util.HexFormat.of()
                            .formatHex(
                                    java.security.MessageDigest.getInstance("SHA-256")
                                            .digest(canonical.toByteArray())));
        } catch (java.security.NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }

    public static void recoverBatchShards(
            TableStore table,
            io.github.rawwise.engine.txn.ingest.MetastoreGlobalCommitMarkerStore decisions)
            throws java.io.IOException {
        synchronized (table) {
            var writable = table.getCurrentWritableInstance();
            if (writable == null) return;
            var dir = writable.path().getParent().resolve(".batch-staging");
            if (!java.nio.file.Files.isDirectory(dir)) return;
            try (var paths = java.nio.file.Files.list(dir)) {
                for (var path : paths.toList()) {
                    String id = path.getFileName().toString();
                    if (!id.matches("batch-shard-[0-9a-f]{64}")) continue;
                    try {
                        byte[] bytes = queryShard(table, id);
                        if (bytes == null) continue;
                        var receipt = io.github.rawwise.txn.BatchShardStage.parseFrom(bytes);
                        var identity = receipt.getShard();
                        if (!table.getTableIdentifier().equals(identity.getTableId())
                                || !id.equals(receipt.getInstanceId())
                                || !id.equals(batchShardInstanceId(identity))
                                || receipt.getWriteSetDigest().size() != 32) continue;
                        var decision =
                                decisions.loadForTable(
                                        identity.getTableId(), identity.getBatchId());
                        if (decision.isEmpty()) continue;
                        var marker = decision.get();
                        if (marker.state() == MarkerState.ABORTED) {
                            var instance = table.getPendingInstance(id);
                            table.removePendingInstanceReference(id);
                            instance.destroy();
                        } else if (isSupersededStage(marker, identity, id)) {
                            var instance = table.getPendingInstance(id);
                            if (!path.equals(instance.path())
                                    || !java.nio.file.Files.isDirectory(
                                            path, java.nio.file.LinkOption.NOFOLLOW_LINKS))
                                continue;
                            table.removePendingInstanceReference(id);
                            try {
                                instance.destroyStagedShard();
                            } finally {
                                instance.close();
                            }
                        }
                        // Reopened data remains PENDING; only a complete global read view exposes
                        // it.
                    } catch (Exception e) {
                        log.warn("Could not reconcile batch shard {}; leaving it for retry", id, e);
                    }
                }
            }
        }
    }

    private static boolean isSupersededStage(
            GlobalCommitMarker marker, BatchShardIdentity identity, String candidateId) {
        if (!marker.isCommitted()
                || identity.getRoutingGeneration().isBlank()
                || !"v1".equals(marker.markerVersion())) return false;

        // Decisions are immutable. Only an explicit replacement for this shard proves it lost.
        var shardIds = new HashSet<Integer>();
        var instanceIds = new HashSet<String>();
        for (var ref : marker.shards()) {
            if (ref.shardId() < 0
                    || ref.status() != ShardStatus.DATA_DURABLE
                    || !shardIds.add(ref.shardId())
                    || ref.dataRefs().size() != 1) return false;
            String instanceId = ref.dataRefs().getFirst();
            if (!instanceId.matches("batch-shard-[0-9a-f]{64}") || !instanceIds.add(instanceId))
                return false;
        }
        return shardIds.contains(identity.getShardId()) && !instanceIds.contains(candidateId);
    }

    private final DynamicMmapStore store;

    DynamicMmapStoreLmdbOps(DynamicMmapStore store) {
        if (store == null) {
            throw new IllegalArgumentException("store must not be null");
        }
        this.store = store;
    }

    @Override
    public List<String> batchPut(
            String tableId,
            long txnId,
            List<byte[]> keys,
            List<byte[]> values,
            long schemaVersion,
            long minSeq,
            long maxSeq)
            throws SinkRetryableException, SinkFatalException {
        TableStore tableStore = store.tableStore(tableId);
        LmdbInstance current = tableStore.getCurrentWritableInstance();
        if (current == null || current.readOnly()) {
            throw new SinkRetryableException(
                    "No writable LMDB instance available for table " + tableId);
        }

        LmdbInstance.BatchPutResult result = current.batchPut(keys, values);
        if (!result.isAllSuccess()) {
            if (result.status() == LmdbInstance.PutStatus.MAP_FULL) {
                throw new SinkRetryableException(
                        "LMDB instance full for table " + tableId + ", retry with new instance");
            }
            throw new SinkFatalException(
                    "LMDB batch put failed for table " + tableId + ": " + result.status());
        }

        try {
            tableStore.addPendingInstance(current);
        } catch (Exception e) {
            tableStore.removePendingInstanceReference(current.instanceId());
            throw new SinkRetryableException(
                    "batchPut succeeded but addPendingInstance failed for table " + tableId, e);
        }

        return List.of(current.instanceId());
    }

    @Override
    public void prepareWithStore(String tableId, List<String> pendingIds, long txnId)
            throws SinkRetryableException, SinkFatalException {
        if (pendingIds == null || pendingIds.isEmpty()) {
            return;
        }
        TableStore tableStore = store.tableStore(tableId);
        for (String instanceId : pendingIds) {
            LmdbInstance instance = tableStore.getPendingInstance(instanceId);
            if (instance == null) {
                throw new SinkFatalException(
                        "Pending instance not found: " + instanceId + " for table " + tableId);
            }
        }
    }

    @Override
    public void commitPendingInstances(
            String tableId, List<String> pendingIds, long txnId, long commitTs)
            throws SinkRetryableException, SinkFatalException {
        TableStore tableStore = store.tableStore(tableId);
        tableStore.commitPendingInstances(pendingIds, txnId, commitTs);
    }

    @Override
    public void rollbackPendingInstances(String tableId, List<String> pendingIds, long txnId)
            throws SinkFatalException {
        TableStore tableStore = store.tableStore(tableId);
        List<String> failed = new ArrayList<>();
        for (String instanceId : pendingIds) {
            try {
                tableStore.rollbackPendingInstance(instanceId);
            } catch (Exception e) {
                log.error("Failed to rollback pending instance {}: {}", instanceId, e.getMessage());
                failed.add(instanceId + "(" + e.getMessage() + ")");
            }
        }
        if (!failed.isEmpty()) {
            throw new SinkFatalException(
                    "Failed to rollback instances: " + failed + " for table " + tableId);
        }
    }

    @Override
    public List<String> getPendingInstanceIds(String tableId, long txnId) {
        TableStore tableStore = store.tableStore(tableId);
        return new ArrayList<>(tableStore.pendingInstanceIds());
    }

    @Override
    public IngestionDataSink.RecoveryResult recoverPendingInstances(String tableId)
            throws SinkRetryableException, SinkFatalException {
        TableStore tableStore = store.tableStore(tableId);
        int recovered = 0;
        int cleaned = 0;
        List<String> errors = new ArrayList<>();

        Set<String> committedIds = new HashSet<>();
        CommitMarker marker = tableStore.commitMarker();
        if (marker != null) {
            try {
                for (CommitMarker.CommitRecord record : marker.scanCommitMarkers()) {
                    committedIds.addAll(record.instanceIds());
                }
            } catch (Exception e) {
                throw new SinkRetryableException(
                        "Failed to scan commit markers for table "
                                + tableId
                                + ", cannot safely determine committed instances - retry later",
                        e);
            }
        }

        List<String> instanceIds = new ArrayList<>(tableStore.pendingInstances().keySet());
        for (String instanceId : instanceIds) {
            if (TableStore.isBatchShardInstance(instanceId)) continue;
            if (committedIds.contains(instanceId)) {
                try {
                    tableStore.recoverCommittedInstance(instanceId);
                    recovered++;
                } catch (Exception e) {
                    errors.add(instanceId + ": recover failed: " + e.getMessage());
                }
            } else {
                try {
                    tableStore.rollbackPendingInstance(instanceId);
                    cleaned++;
                } catch (Exception e) {
                    errors.add(instanceId + ": rollback failed: " + e.getMessage());
                }
            }
        }

        return new IngestionDataSink.RecoveryResult(recovered, cleaned, errors);
    }
}
