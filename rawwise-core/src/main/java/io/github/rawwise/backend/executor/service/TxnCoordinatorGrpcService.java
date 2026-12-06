package io.github.rawwise.backend.executor.service;

import com.google.protobuf.ByteString;
import io.github.rawwise.backend.routing.RoutingCoordinator;
import io.github.rawwise.backend.routing.ShardId;
import io.github.rawwise.backend.wal.WAL;
import io.github.rawwise.backend.wal.WALRecord;
import io.github.rawwise.engine.storage.DynamicMmapStoreLmdbOps;
import io.github.rawwise.engine.storage.table.TableStore;
import io.github.rawwise.engine.txn.IsolationLevel;
import io.github.rawwise.engine.txn.orchestrate.TxnOrchestrator;
import io.github.rawwise.engine.txn.state.TxnContext;
import io.github.rawwise.engine.txn.state.TxnResult;
import io.github.rawwise.txn.AbortBatchRequest;
import io.github.rawwise.txn.AbortBatchResponse;
import io.github.rawwise.txn.AbortTxnRequest;
import io.github.rawwise.txn.AbortTxnResponse;
import io.github.rawwise.txn.BatchShardIdentity;
import io.github.rawwise.txn.BatchShardStage;
import io.github.rawwise.txn.BeginBatchRequest;
import io.github.rawwise.txn.BeginBatchResponse;
import io.github.rawwise.txn.BeginTxnRequest;
import io.github.rawwise.txn.BeginTxnResponse;
import io.github.rawwise.txn.CommitBatchRequest;
import io.github.rawwise.txn.CommitBatchResponse;
import io.github.rawwise.txn.CommitTxnRequest;
import io.github.rawwise.txn.CommitTxnResponse;
import io.github.rawwise.txn.QueryBatchStatusRequest;
import io.github.rawwise.txn.QueryBatchStatusResponse;
import io.github.rawwise.txn.StageBatchShardRequest;
import io.github.rawwise.txn.TxnCoordinatorServiceGrpc;
import io.github.rawwise.txn.TxnOutcome;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.stub.StreamObserver;
import java.nio.ByteBuffer;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Function;
import lombok.extern.slf4j.Slf4j;

@Slf4j
public final class TxnCoordinatorGrpcService
        extends TxnCoordinatorServiceGrpc.TxnCoordinatorServiceImplBase {

    private final TxnOrchestrator orchestrator;
    private final Set<String> servedTableIds;
    private final ConcurrentHashMap<Long, TxnContext> activeTxnContexts = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, TxnContext> recoverableContexts =
            new ConcurrentHashMap<>();

    public TxnContext getActiveContext(long txnId, String recoveryId) {
        var ctx =
                recoveryId.isEmpty()
                        ? activeTxnContexts.get(txnId)
                        : recoverableContexts.get(recoveryId);
        return ctx != null && ctx.txnId() == txnId ? ctx : null;
    }

    private void removeContext(TxnContext ctx, String recoveryId) {
        if (recoveryId.isEmpty()) activeTxnContexts.remove(ctx.txnId(), ctx);
        else recoverableContexts.remove(recoveryId, ctx);
    }

    private volatile long acceptedEpoch = 0;

    public TxnCoordinatorGrpcService(TxnOrchestrator orchestrator) {
        this(orchestrator, Set.of());
    }

    private final Function<String, TableStore> shardTables;
    private final RoutingCoordinator shardRouting;
    private final String executorId;
    private final WAL shardWal;
    private final io.github.rawwise.engine.txn.ingest.MetastoreGlobalCommitMarkerStore
            shardDecisions;

    public TxnCoordinatorGrpcService(TxnOrchestrator orchestrator, Set<String> servedTableIds) {
        this(orchestrator, servedTableIds, null, null, null, null, null);
    }

    public TxnCoordinatorGrpcService(
            TxnOrchestrator orchestrator,
            Set<String> servedTableIds,
            Function<String, TableStore> shardTables,
            RoutingCoordinator shardRouting,
            String executorId,
            WAL shardWal,
            io.github.rawwise.metastore.Metastore decisionMetastore) {
        this.orchestrator = orchestrator;
        this.servedTableIds = Set.copyOf(servedTableIds);
        this.shardTables = shardTables;
        this.shardRouting = shardRouting;
        this.executorId = executorId;
        this.shardWal = shardWal;
        this.shardDecisions =
                decisionMetastore == null
                        ? null
                        : new io.github.rawwise.engine.txn.ingest.MetastoreGlobalCommitMarkerStore(
                                decisionMetastore);
    }

    @Override
    public void stageBatchShard(
            StageBatchShardRequest request, StreamObserver<BatchShardStage> observer) {
        try {
            var identity = request.getShard();
            var table = validateShardRoute(identity);
            var rows = new ArrayList<>(request.getRowsList());
            rows.sort(
                    java.util.Comparator.comparing(
                            io.github.rawwise.txn.BatchShardRow::getKey,
                            ByteString.unsignedLexicographicalComparator()));
            var keys = new ArrayList<byte[]>();
            var values = new ArrayList<byte[]>();
            var digest = sha256();
            ByteString previous = null;
            for (var row : rows) {
                if (row.getKey().isEmpty()
                        || row.getValue().isEmpty()
                        || row.getKey().equals(previous)) {
                    throw Status.INVALID_ARGUMENT
                            .withDescription("Empty row or duplicate key")
                            .asRuntimeException();
                }
                previous = row.getKey();
                byte[] key = row.getKey().toByteArray();
                byte[] value = row.getValue().toByteArray();
                keys.add(key);
                values.add(value);
                digest.update(
                        ByteBuffer.allocate(Integer.BYTES * 2)
                                .putInt(key.length)
                                .putInt(value.length)
                                .array());
                digest.update(key);
                digest.update(value);
            }
            var stage =
                    BatchShardStage.newBuilder()
                            .setShard(identity)
                            .setInstanceId(instanceId(identity))
                            .setWriteSetDigest(ByteString.copyFrom(digest.digest()))
                            .build();
            BatchShardStage stored;
            synchronized (table) {
                var outcome =
                        shardDecisions.loadForTable(identity.getTableId(), identity.getBatchId());
                if (outcome.isPresent() && !outcome.get().isCommitted()) {
                    throw Status.FAILED_PRECONDITION
                            .withDescription("Batch already decided")
                            .asRuntimeException();
                }
                if (outcome.isPresent()) {
                    byte[] existing =
                            DynamicMmapStoreLmdbOps.queryShard(table, stage.getInstanceId());
                    if (existing == null
                            || outcome.get().shards().stream()
                                    .noneMatch(
                                            ref ->
                                                    ref.shardId() == identity.getShardId()
                                                            && ref.taskAttemptId()
                                                                    .equals(executorId)
                                                            && ref.preparedTxnId()
                                                                    .equals(
                                                                            Long.toString(
                                                                                    identity
                                                                                            .getRoutingEpoch()))
                                                            && ref.dataRefs()
                                                                    .equals(
                                                                            java.util.List.of(
                                                                                    stage
                                                                                            .getInstanceId())))) {
                        throw Status.FAILED_PRECONDITION
                                .withDescription("Batch already committed")
                                .asRuntimeException();
                    }
                    stored = BatchShardStage.parseFrom(existing);
                } else {
                    stored =
                            BatchShardStage.parseFrom(
                                    DynamicMmapStoreLmdbOps.stageShard(
                                            table,
                                            stage.getInstanceId(),
                                            keys,
                                            values,
                                            stage.toByteArray(),
                                            () ->
                                                    shardWal.append(
                                                            WALRecord.createBatchShardStage(
                                                                    identity.getTableId(),
                                                                    stage.toByteArray()),
                                                            true)));
                    var decided =
                            shardDecisions.loadForTable(
                                    identity.getTableId(), identity.getBatchId());
                    if (decided.isPresent() && !decided.get().isCommitted()) {
                        DynamicMmapStoreLmdbOps.recoverBatchShards(table, shardDecisions);
                        throw Status.FAILED_PRECONDITION
                                .withDescription("Batch already decided")
                                .asRuntimeException();
                    }
                }
            }
            verifyReceipt(stored, identity);
            if (!stored.getWriteSetDigest().equals(stage.getWriteSetDigest())) {
                throw Status.ALREADY_EXISTS
                        .withDescription("Shard already staged a different write set")
                        .asRuntimeException();
            }
            validateShardRoute(identity);
            observer.onNext(stored);
            observer.onCompleted();
        } catch (StatusRuntimeException e) {
            observer.onError(e);
        } catch (Exception e) {
            log.warn("Unable to stage batch shard", e);
            observer.onError(
                    Status.UNAVAILABLE
                            .withDescription("Unable to stage batch shard")
                            .asRuntimeException());
        }
    }

    @Override
    public void queryBatchShardStage(
            BatchShardIdentity identity, StreamObserver<BatchShardStage> observer) {
        try {
            var table = validateShardRoute(identity);
            var receipt = DynamicMmapStoreLmdbOps.queryShard(table, instanceId(identity));
            if (receipt == null) throw Status.NOT_FOUND.asRuntimeException();
            var stage = BatchShardStage.parseFrom(receipt);
            verifyReceipt(stage, identity);
            validateShardRoute(identity);
            observer.onNext(stage);
            observer.onCompleted();
        } catch (StatusRuntimeException e) {
            observer.onError(e);
        } catch (Exception e) {
            log.warn("Unable to query staged batch shard", e);
            observer.onError(
                    Status.UNAVAILABLE
                            .withDescription("Unable to query staged batch shard")
                            .asRuntimeException());
        }
    }

    private TableStore validateShardRoute(BatchShardIdentity identity) {
        if (shardTables == null
                || shardRouting == null
                || shardWal == null
                || shardDecisions == null) {
            throw Status.UNIMPLEMENTED.asRuntimeException();
        }
        if (identity.getTableId().isBlank()
                || identity.getBatchId().isBlank()
                || identity.getShardId() < 0
                || identity.getRoutingEpoch() < 0) {
            throw Status.INVALID_ARGUMENT
                    .withDescription("Incomplete batch shard identity")
                    .asRuntimeException();
        }
        var owner = shardRouting.lookupOwner(new ShardId(identity.getShardId()));
        if (!owner.assigned()
                || !owner.assignment().executorId().equals(executorId)
                || owner.assignment().epoch().value() != identity.getRoutingEpoch()
                || !servedTableIds.contains(identity.getTableId())) {
            throw Status.FAILED_PRECONDITION
                    .withDescription("Batch shard routing changed")
                    .asRuntimeException();
        }
        return shardTables.apply(identity.getTableId());
    }

    private static String instanceId(BatchShardIdentity identity) {
        return DynamicMmapStoreLmdbOps.batchShardInstanceId(identity);
    }

    private static void verifyReceipt(BatchShardStage stage, BatchShardIdentity identity) {
        if (!stage.getShard().equals(identity)
                || !stage.getInstanceId().equals(instanceId(identity))
                || stage.getWriteSetDigest().size() != 32) {
            throw Status.DATA_LOSS
                    .withDescription("Invalid batch shard receipt")
                    .asRuntimeException();
        }
    }

    private static MessageDigest sha256() {
        try {
            return MessageDigest.getInstance("SHA-256");
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }

    private boolean rejectUnroutedTables(Set<String> tableIds, StreamObserver<?> observer) {
        if (!servedTableIds.isEmpty()
                && (tableIds.isEmpty() || !servedTableIds.containsAll(tableIds))) {
            observer.onError(
                    io.grpc.Status.FAILED_PRECONDITION
                            .withDescription(
                                    "Transaction tables are not routed on this node: " + tableIds)
                            .asRuntimeException());
            return true;
        }
        return false;
    }

    public TxnContext getActiveContext(long txnId) {
        return getActiveContext(txnId, "");
    }

    @Override
    public void getTxnRecoveryCapability(
            io.github.rawwise.txn.TxnRecoveryCapabilityRequest request,
            StreamObserver<io.github.rawwise.txn.TxnRecoveryCapabilityResponse> observer) {
        observer.onNext(
                io.github.rawwise.txn.TxnRecoveryCapabilityResponse.newBuilder()
                        .setSupported(true)
                        .build());
        observer.onCompleted();
    }

    @Override
    public void beginTxn(
            BeginTxnRequest request, StreamObserver<BeginTxnResponse> responseObserver) {
        if (request.getEnableRecovery()) {
            responseObserver.onError(
                    io.grpc.Status.FAILED_PRECONDITION
                            .withDescription(
                                    "Recoverable transactions must begin at the coordinator")
                            .asRuntimeException());
            return;
        }
        Set<String> tableIds = Set.copyOf(request.getTableIdsList());
        if (rejectUnroutedTables(tableIds, responseObserver)) return;
        IsolationLevel level = IsolationLevel.fromString(request.getIsolationLevel());

        log.info("beginTxn: tables={} level={}", tableIds, level);

        try {
            TxnContext ctx = orchestrator.begin(tableIds, level);
            String recoveryId = request.getExecutorRecoveryId();
            if (recoveryId.isEmpty()) activeTxnContexts.put(ctx.txnId(), ctx);
            else if (recoverableContexts.putIfAbsent(recoveryId, ctx) != null) {
                throw new IllegalStateException("Duplicate executor transaction identity");
            }

            Map<String, String> nodeAssignments = new HashMap<>();
            for (String tableId : tableIds) {
                nodeAssignments.put(tableId, "local");
            }

            BeginTxnResponse response =
                    BeginTxnResponse.newBuilder()
                            .setTxnId(ctx.txnId())
                            .setRecoveryId(recoveryId)
                            .putAllNodeAssignments(nodeAssignments)
                            .build();
            responseObserver.onNext(response);
            responseObserver.onCompleted();
        } catch (Exception e) {
            log.error("beginTxn: failed", e);
            responseObserver.onError(
                    io.grpc.Status.INTERNAL
                            .withDescription("BeginTxn failed: " + e.getMessage())
                            .asRuntimeException());
        }
    }

    @Override
    public void commitTxn(
            CommitTxnRequest request, StreamObserver<CommitTxnResponse> responseObserver) {
        long txnId = request.getTxnId();
        log.info("commitTxn: txnId={}", txnId);

        try {
            String recoveryId = request.getRecoveryId();
            TxnContext ctx = getActiveContext(txnId, recoveryId);
            TxnResult result;
            if (ctx == null) {
                var retried =
                        recoveryId.isEmpty()
                                ? orchestrator.retryCommit(txnId)
                                : java.util.Optional.<TxnResult>empty();
                result =
                        retried.orElseGet(
                                () -> new TxnResult.OutcomeUnknown("Unknown txnId: " + txnId));
            } else {
                result = orchestrator.commit(ctx);
                if (result instanceof TxnResult.CommitOk
                        || result instanceof TxnResult.AlreadyCommitted
                        || result instanceof TxnResult.CommitConflict
                        || result instanceof TxnResult.AbortResult) {
                    removeContext(ctx, recoveryId);
                }
            }

            CommitTxnResponse.Builder builder = CommitTxnResponse.newBuilder();
            switch (result) {
                case TxnResult.CommitOk ok ->
                        builder.setSuccess(true)
                                .setCommitTs(ok.commitTs())
                                .setOutcome(TxnOutcome.TXN_OUTCOME_COMMITTED);
                case TxnResult.AlreadyCommitted committed ->
                        builder.setSuccess(true)
                                .setCommitTs(committed.commitTs())
                                .setOutcome(TxnOutcome.TXN_OUTCOME_COMMITTED);
                case TxnResult.CommitConflict conflict ->
                        builder.setConflictReason(conflict.reason())
                                .setOutcome(TxnOutcome.TXN_OUTCOME_OCC_CONFLICT);
                case TxnResult.AbortResult abort ->
                        builder.setConflictReason(abort.reason())
                                .setOutcome(TxnOutcome.TXN_OUTCOME_ABORTED);
                case TxnResult.OutcomeUnknown unknown ->
                        builder.setConflictReason(unknown.reason())
                                .setOutcome(TxnOutcome.TXN_OUTCOME_UNKNOWN);
            }

            responseObserver.onNext(builder.build());
            responseObserver.onCompleted();
        } catch (Exception e) {
            log.error("commitTxn: txnId={} failed", txnId, e);
            responseObserver.onError(
                    io.grpc.Status.INTERNAL
                            .withDescription("CommitTxn failed: " + e.getMessage())
                            .asRuntimeException());
        }
    }

    @Override
    public void abortTxn(
            AbortTxnRequest request, StreamObserver<AbortTxnResponse> responseObserver) {
        long txnId = request.getTxnId();
        log.info("abortTxn: txnId={}", txnId);

        try {
            String recoveryId = request.getRecoveryId();
            TxnContext ctx = getActiveContext(txnId, recoveryId);
            TxnResult result =
                    ctx == null
                            ? (recoveryId.isEmpty()
                                            ? orchestrator.retryAbort(txnId)
                                            : java.util.Optional.<TxnResult>empty())
                                    .orElseGet(
                                            () ->
                                                    new TxnResult.OutcomeUnknown(
                                                            "Abort not confirmed for txnId: "
                                                                    + txnId))
                            : orchestrator.abort(ctx);
            AbortTxnResponse.Builder builder =
                    AbortTxnResponse.newBuilder().setReason(result.message());
            switch (result) {
                case TxnResult.AbortResult aborted -> {
                    if (ctx != null) removeContext(ctx, recoveryId);
                    builder.setSuccess(true).setOutcome(TxnOutcome.TXN_OUTCOME_ABORTED);
                }
                case TxnResult.CommitOk ok ->
                        builder.setCommitTs(ok.commitTs())
                                .setOutcome(TxnOutcome.TXN_OUTCOME_COMMITTED);
                case TxnResult.AlreadyCommitted committed ->
                        builder.setCommitTs(committed.commitTs())
                                .setOutcome(TxnOutcome.TXN_OUTCOME_COMMITTED);
                default -> builder.setOutcome(TxnOutcome.TXN_OUTCOME_UNKNOWN);
            }
            responseObserver.onNext(builder.build());
            responseObserver.onCompleted();
        } catch (Exception e) {
            log.error("abortTxn: txnId={} failed", txnId, e);
            responseObserver.onError(
                    io.grpc.Status.INTERNAL
                            .withDescription("AbortTxn failed: " + e.getMessage())
                            .asRuntimeException());
        }
    }

    @Override
    public void beginBatch(
            BeginBatchRequest request, StreamObserver<BeginBatchResponse> responseObserver) {
        String batchId = request.getBatchId();
        String tableId = request.getTableId();
        if (rejectUnroutedTables(Set.of(tableId), responseObserver)) return;
        int expectedShardCount = request.getExpectedShardCount();
        long epoch = request.getEpoch();

        log.info(
                "beginBatch: batchId={} tableId={} expectedShardCount={} epoch={}",
                batchId,
                tableId,
                expectedShardCount,
                epoch);

        if (epoch != 0) {
            if (epoch < acceptedEpoch) {
                log.warn(
                        "beginBatch: STALE_EPOCH rejected, batchId={} epoch={} acceptedEpoch={}",
                        batchId,
                        epoch,
                        acceptedEpoch);
                responseObserver.onError(
                        io.grpc.Status.FAILED_PRECONDITION
                                .withDescription(
                                        "STALE_EPOCH: request epoch "
                                                + epoch
                                                + " < accepted epoch "
                                                + acceptedEpoch)
                                .asRuntimeException());
                return;
            }
            acceptedEpoch = epoch;
        }

        try {
            BeginBatchResponse response =
                    BeginBatchResponse.newBuilder().setBatchId(batchId).build();
            responseObserver.onNext(response);
            responseObserver.onCompleted();
        } catch (Exception e) {
            log.error("beginBatch: batchId={} failed", batchId, e);
            responseObserver.onError(
                    io.grpc.Status.INTERNAL
                            .withDescription("BeginBatch failed: " + e.getMessage())
                            .asRuntimeException());
        }
    }

    @Override
    public void commitBatch(
            CommitBatchRequest request, StreamObserver<CommitBatchResponse> responseObserver) {
        String batchId = request.getBatchId();
        String tableId = request.getTableId();
        if (rejectUnroutedTables(Set.of(tableId), responseObserver)) return;
        String idempotencyKey = request.getIdempotencyKey();

        log.info(
                "commitBatch: batchId={} tableId={} idempotencyKey={}",
                batchId,
                tableId,
                idempotencyKey);

        // The RPC carries neither a write set nor a durable staged-transaction reference.
        responseObserver.onNext(
                CommitBatchResponse.newBuilder()
                        .setSuccess(false)
                        .setConflictReason(
                                "Batch RPC has no write set or staged transaction reference; commit rejected")
                        .build());
        responseObserver.onCompleted();
    }

    @Override
    public void abortBatch(
            AbortBatchRequest request, StreamObserver<AbortBatchResponse> responseObserver) {
        String idempotencyKey = request.getIdempotencyKey();
        log.info("abortBatch: idempotencyKey={}", idempotencyKey);

        try {
            TxnResult result = orchestrator.abortBatch(idempotencyKey);

            AbortBatchResponse.Builder builder = AbortBatchResponse.newBuilder();
            if (result instanceof TxnResult.AbortResult abort) {
                builder.setSuccess(true).setReason(abort.reason());
            } else if (result instanceof TxnResult.CommitConflict conflict) {
                builder.setSuccess(false).setReason(conflict.reason());
            } else if (result instanceof TxnResult.CommitOk committed) {
                builder.setSuccess(false).setReason("Already committed at " + committed.commitTs());
            } else if (result instanceof TxnResult.AlreadyCommitted committed) {
                builder.setSuccess(false).setReason("Already committed at " + committed.commitTs());
            } else {
                builder.setSuccess(false).setReason("Abort outcome not confirmed: " + result);
            }

            responseObserver.onNext(builder.build());
            responseObserver.onCompleted();
        } catch (Exception e) {
            log.error("abortBatch: idempotencyKey={} failed", idempotencyKey, e);
            responseObserver.onError(
                    io.grpc.Status.INTERNAL
                            .withDescription("AbortBatch failed: " + e.getMessage())
                            .asRuntimeException());
        }
    }

    @Override
    public void queryBatchStatus(
            QueryBatchStatusRequest request,
            StreamObserver<QueryBatchStatusResponse> responseObserver) {
        String idempotencyKey = request.getIdempotencyKey();
        log.info("queryBatchStatus: idempotencyKey={}", idempotencyKey);

        try {
            String recoveryDecision = orchestrator.decideBatchRecovery(idempotencyKey);

            QueryBatchStatusResponse response =
                    QueryBatchStatusResponse.newBuilder()
                            .setState(recoveryDecision)
                            .setDescription(recoveryDecision)
                            .build();
            responseObserver.onNext(response);
            responseObserver.onCompleted();
        } catch (Exception e) {
            log.error("queryBatchStatus: idempotencyKey={} failed", idempotencyKey, e);
            responseObserver.onError(
                    io.grpc.Status.INTERNAL
                            .withDescription("QueryBatchStatus failed: " + e.getMessage())
                            .asRuntimeException());
        }
    }
}
