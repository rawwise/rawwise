package io.github.rawwise.backend.server.txn;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.rawwise.backend.routing.InMemoryRoutingCoordinator;
import io.github.rawwise.backend.routing.RoutingCoordinator;
import io.github.rawwise.backend.routing.ShardAssignment;
import io.github.rawwise.backend.routing.ShardId;
import io.github.rawwise.backend.routing.ShardLookupResult;
import io.github.rawwise.backend.server.auth.Principal;
import io.github.rawwise.engine.txn.IsolationLevel;
import io.github.rawwise.engine.txn.ingest.BatchState;
import io.github.rawwise.engine.txn.ingest.CommitLedger;
import io.github.rawwise.engine.txn.ingest.CommitLedgerStore;
import io.github.rawwise.engine.txn.ingest.GlobalCommitMarker;
import io.github.rawwise.engine.txn.ingest.GlobalCommitMarkerStore;
import io.github.rawwise.engine.txn.ingest.LeaseInfo;
import io.github.rawwise.engine.txn.ingest.MarkerState;
import io.github.rawwise.engine.txn.ingest.MetastoreGlobalCommitMarkerStore;
import io.github.rawwise.engine.txn.ingest.ShardRef;
import io.github.rawwise.engine.txn.ingest.ShardStatus;
import io.github.rawwise.engine.txn.ingest.WriterInfo;
import io.github.rawwise.engine.txn.state.TxnResult;
import io.github.rawwise.metastore.Metastore;
import io.github.rawwise.metastore.Mutation;
import io.github.rawwise.metastore.Precondition;
import io.github.rawwise.txn.AbortBatchRequest;
import io.github.rawwise.txn.AbortTxnRequest;
import io.github.rawwise.txn.BeginBatchRequest;
import io.github.rawwise.txn.BeginBatchResponse;
import io.github.rawwise.txn.BeginTxnRequest;
import io.github.rawwise.txn.BeginTxnResponse;
import io.github.rawwise.txn.CommitBatchRequest;
import io.github.rawwise.txn.CommitBatchResponse;
import io.github.rawwise.txn.CommitTxnRequest;
import io.github.rawwise.txn.CommitTxnResponse;
import io.github.rawwise.txn.QueryTxnOutcomeResponse;
import io.github.rawwise.txn.TxnCoordinatorServiceGrpc;
import io.github.rawwise.txn.TxnOutcome;
import io.grpc.ManagedChannel;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import lombok.extern.slf4j.Slf4j;

@Slf4j
public final class DefaultServerTxnCoordinator implements ServerTxnCoordinator {

    private static final String DEFAULT_CATALOG = "rawwise";
    private static final String DEFAULT_DATABASE = "default";
    private static final long LEASE_DURATION_MS = 300_000L;

    private final Map<String, TxnCoordinatorServiceGrpc.TxnCoordinatorServiceBlockingStub>
            executorStubs;
    private final RoutingCoordinator routingCoordinator;
    private final int grpcTimeoutSeconds;
    private final CommitLedgerStore commitLedgerStore;
    private final GlobalCommitMarkerStore globalCommitMarkerStore;

    private static final ObjectMapper OUTCOME_MAPPER = new ObjectMapper();
    private final Metastore outcomeMetastore;
    private final ConcurrentHashMap<String, RecoverableTxn> recoverableTxns =
            new ConcurrentHashMap<>();
    private final ConcurrentHashMap<Long, TxnHandle> activeTxns = new ConcurrentHashMap<>();

    private record Owner(
            String tenant, String user, io.github.rawwise.backend.server.auth.Role role) {
        static Owner from(Principal principal) {
            if (principal == null
                    || principal.tenantId() == null
                    || principal.tenantId().isBlank()
                    || principal.userId() == null
                    || principal.userId().isBlank()) return null;
            return new Owner(principal.tenantId(), principal.userId(), principal.role());
        }
    }

    private record TerminalOutcome(
            Owner owner,
            Set<String> tables,
            String executor,
            long txnId,
            TxnOutcome outcome,
            long commitTs,
            String reason) {
        QueryTxnOutcomeResponse response() {
            return QueryTxnOutcomeResponse.newBuilder()
                    .setTxnId(txnId)
                    .setOutcome(outcome)
                    .setCommitTs(commitTs)
                    .setReason(reason)
                    .build();
        }
    }

    private static final class RecoverableTxn {
        final TxnHandle handle;
        final Owner owner;
        final String executor;
        TxnResult result;

        RecoverableTxn(TxnHandle handle, Owner owner, String executor) {
            this.handle = handle;
            this.owner = owner;
            this.executor = executor;
        }
    }

    private final ConcurrentHashMap<String, BatchHandle> activeBatches = new ConcurrentHashMap<>();
    private final Set<BatchHandle> uncertainStagedDecisions = ConcurrentHashMap.newKeySet();

    public DefaultServerTxnCoordinator(
            Map<String, ManagedChannel> executorChannels,
            RoutingCoordinator routingCoordinator,
            int grpcTimeoutSeconds) {
        this(executorChannels, routingCoordinator, grpcTimeoutSeconds, null, null);
    }

    public DefaultServerTxnCoordinator(
            Map<String, ManagedChannel> executorChannels,
            RoutingCoordinator routingCoordinator,
            int grpcTimeoutSeconds,
            CommitLedgerStore commitLedgerStore,
            GlobalCommitMarkerStore globalCommitMarkerStore) {
        this(
                executorChannels,
                routingCoordinator,
                grpcTimeoutSeconds,
                commitLedgerStore,
                globalCommitMarkerStore,
                null);
    }

    public DefaultServerTxnCoordinator(
            Map<String, ManagedChannel> executorChannels,
            RoutingCoordinator routingCoordinator,
            int grpcTimeoutSeconds,
            CommitLedgerStore commitLedgerStore,
            GlobalCommitMarkerStore globalCommitMarkerStore,
            Metastore outcomeMetastore) {
        this.outcomeMetastore = outcomeMetastore;
        this.routingCoordinator = Objects.requireNonNull(routingCoordinator, "routingCoordinator");
        this.grpcTimeoutSeconds = grpcTimeoutSeconds;
        this.commitLedgerStore = commitLedgerStore;
        this.globalCommitMarkerStore = globalCommitMarkerStore;
        if (routingCoordinator instanceof InMemoryRoutingCoordinator routing
                && routing.hasRouteAuthority()
                && !stagedDecisionsEnabled()) {
            throw new IllegalArgumentException(
                    "Route authority and staged decision must share a metastore");
        }
        this.executorStubs = new HashMap<>();
        for (var entry : executorChannels.entrySet()) {
            this.executorStubs.put(
                    entry.getKey(), TxnCoordinatorServiceGrpc.newBlockingStub(entry.getValue()));
        }
    }

    public void recoverOnStartup() {
        var summary = new BatchRecoveryExecutor(this, commitLedgerStore).recoverAll();
        if (summary.failed() != 0 || summary.skipped() != 0) {
            throw new IllegalStateException(
                    "Incomplete transaction recovery prevents startup: " + summary);
        }
    }

    @Override
    public TxnHandle beginTxn(Set<String> tableIds, IsolationLevel level) {
        return beginTxn(tableIds, level, null);
    }

    @Override
    public boolean supportsTxnRecovery(Principal principal) {
        return outcomeMetastore != null && Owner.from(principal) != null;
    }

    @Override
    public TxnHandle beginRecoverableTxn(
            Set<String> tableIds, IsolationLevel level, Principal principal) {
        Owner owner = Owner.from(principal);
        if (owner == null || outcomeMetastore == null) {
            throw new IllegalStateException(
                    "Authenticated transaction recovery requires an outcome Metastore");
        }
        return beginTxn(tableIds, level, owner);
    }

    private TxnHandle beginTxn(Set<String> tableIds, IsolationLevel level, Owner owner) {
        String recoveryId = owner == null ? "" : UUID.randomUUID().toString();
        log.info("beginTxn: tables={} level={}", tableIds, level);

        Map<String, String> nodeAssignments = resolveNodeAssignments(tableIds);

        if (nodeAssignments.isEmpty()
                || nodeAssignments.size() != tableIds.size()
                || !executorStubs.keySet().containsAll(nodeAssignments.values())) {
            throw new IllegalStateException(
                    "Transaction requires a routed executor for every table");
        }
        String targetNode = pickTargetNode(nodeAssignments);
        BeginTxnRequest request =
                BeginTxnRequest.newBuilder()
                        .addAllTableIds(tableIds)
                        .setIsolationLevel(level.name())
                        .setExecutorRecoveryId(recoveryId)
                        .build();
        TxnCoordinatorServiceGrpc.TxnCoordinatorServiceBlockingStub stub =
                executorStubs.get(targetNode);
        if (owner != null
                && !stub.withDeadlineAfter(grpcTimeoutSeconds, TimeUnit.SECONDS)
                        .getTxnRecoveryCapability(
                                io.github.rawwise.txn.TxnRecoveryCapabilityRequest
                                        .getDefaultInstance())
                        .getSupported()) {
            throw new IllegalStateException("Executor does not support transaction recovery");
        }
        BeginTxnResponse response =
                stub.withDeadlineAfter(grpcTimeoutSeconds, TimeUnit.SECONDS).beginTxn(request);
        if (!recoveryId.equals(response.getRecoveryId())) {
            throw new IllegalStateException(
                    "Executor did not bind the transaction recovery identity");
        }
        long txnId = response.getTxnId();
        Map<String, String> responseAssignments = response.getNodeAssignmentsMap();

        if (txnId <= 0) {
            throw new RuntimeException("Failed to begin transaction: no valid txnId received");
        }

        Map<String, String> mergedAssignments = new HashMap<>(nodeAssignments);
        responseAssignments.forEach(
                (table, node) -> {
                    if (!"local".equals(node)) {
                        mergedAssignments.put(table, node);
                    }
                });

        TxnHandle handle =
                new TxnHandle(
                        txnId,
                        level,
                        tableIds,
                        mergedAssignments,
                        System.currentTimeMillis(),
                        recoveryId);
        if (owner == null) {
            activeTxns.put(txnId, handle);
        } else {
            recoverableTxns.put(recoveryId, new RecoverableTxn(handle, owner, targetNode));
        }

        log.info("beginTxn: txnId={} nodeAssignments={}", txnId, mergedAssignments);
        return handle;
    }

    @Override
    public TxnResult commitTxn(long txnId) {
        TxnHandle handle = activeTxns.get(txnId);
        if (handle == null) {
            log.warn("commitTxn: unknown txnId={}", txnId);
            return new TxnResult.OutcomeUnknown("Unknown txnId: " + txnId);
        }

        log.info("commitTxn: txnId={}", txnId);

        String targetNode = pickTargetNode(handle.nodeAssignments());
        if (targetNode == null) {
            return new TxnResult.OutcomeUnknown(
                    "Transaction outcome requires recovery; no target node for txnId: " + txnId);
        }

        TxnCoordinatorServiceGrpc.TxnCoordinatorServiceBlockingStub stub =
                executorStubs.get(targetNode);
        if (stub == null) {
            return new TxnResult.OutcomeUnknown(
                    "Transaction outcome requires recovery; no gRPC stub for node: " + targetNode);
        }

        CommitTxnRequest request = CommitTxnRequest.newBuilder().setTxnId(txnId).build();

        try {
            CommitTxnResponse response =
                    stub.withDeadlineAfter(grpcTimeoutSeconds, TimeUnit.SECONDS).commitTxn(request);

            if (response.getSuccess()) {
                log.info("commitTxn: txnId={} committed at ts={}", txnId, response.getCommitTs());
                activeTxns.remove(txnId, handle);
                return new TxnResult.CommitOk(response.getCommitTs());
            }
            return switch (response.getOutcome()) {
                case TXN_OUTCOME_OCC_CONFLICT -> {
                    activeTxns.remove(txnId, handle);
                    yield new TxnResult.CommitConflict(response.getConflictReason());
                }
                case TXN_OUTCOME_ABORTED -> {
                    activeTxns.remove(txnId, handle);
                    yield new TxnResult.AbortResult(txnId, response.getConflictReason());
                }
                default -> new TxnResult.OutcomeUnknown(response.getConflictReason());
            };
        } catch (Exception e) {
            log.error("commitTxn: txnId={} gRPC error: {}", txnId, e.getMessage());
            return new TxnResult.OutcomeUnknown(
                    "Transaction outcome requires recovery; gRPC error: " + e.getMessage());
        }
    }

    @Override
    public TxnResult abortTxn(long txnId) {
        TxnHandle handle = activeTxns.get(txnId);
        if (handle == null) {
            log.warn("abortTxn: unknown txnId={}", txnId);
            return new TxnResult.OutcomeUnknown("Abort not confirmed; unknown txnId: " + txnId);
        }

        log.info("abortTxn: txnId={}", txnId);

        String targetNode = pickTargetNode(handle.nodeAssignments());
        if (targetNode == null) {
            return new TxnResult.OutcomeUnknown(
                    "Abort requires recovery; no target node for txnId: " + txnId);
        }
        var stub = executorStubs.get(targetNode);
        if (stub == null) {
            return new TxnResult.OutcomeUnknown(
                    "Abort requires recovery; no gRPC stub for node: " + targetNode);
        }
        AbortTxnRequest request = AbortTxnRequest.newBuilder().setTxnId(txnId).build();
        try {
            var response =
                    stub.withDeadlineAfter(grpcTimeoutSeconds, TimeUnit.SECONDS).abortTxn(request);
            if (!response.getSuccess() || response.getOutcome() != TxnOutcome.TXN_OUTCOME_ABORTED) {
                if (response.getOutcome() == TxnOutcome.TXN_OUTCOME_COMMITTED) {
                    return new TxnResult.AlreadyCommitted(response.getCommitTs());
                }
                return new TxnResult.OutcomeUnknown(
                        "Abort not confirmed; requires recovery: " + response.getReason());
            }
            activeTxns.remove(txnId, handle);
            return new TxnResult.AbortResult(txnId, response.getReason());
        } catch (Exception e) {
            log.warn("abortTxn: gRPC call failed for txnId={}: {}", txnId, e.getMessage());
            return new TxnResult.OutcomeUnknown(
                    "Abort outcome requires recovery; gRPC error: " + e.getMessage());
        }
    }

    @Override
    public TxnResult finishRecoverableTxn(
            long txnId, String recoveryId, Principal principal, boolean commit) {
        Owner owner = Owner.from(principal);
        if (owner == null) return unknownOutcome();
        var txn = recoverableTxns.get(recoveryId);
        if (txn == null) return toResult(queryTxnOutcome(recoveryId, principal), txnId, commit);
        if (!owner.equals(txn.owner) || txnId != txn.handle.txnId()) return unknownOutcome();

        synchronized (txn) {
            if (recoverableTxns.get(recoveryId) != txn) {
                return toResult(queryTxnOutcome(recoveryId, principal), txnId, commit);
            }
            if (txn.result == null) txn.result = finishOnExecutor(txn, commit);
            if (txn.result instanceof TxnResult.OutcomeUnknown) return txn.result;

            var record =
                    switch (txn.result) {
                        case TxnResult.CommitOk ok ->
                                terminal(txn, TxnOutcome.TXN_OUTCOME_COMMITTED, ok.commitTs(), "");
                        case TxnResult.AlreadyCommitted ok ->
                                terminal(txn, TxnOutcome.TXN_OUTCOME_COMMITTED, ok.commitTs(), "");
                        case TxnResult.CommitConflict conflict ->
                                terminal(
                                        txn,
                                        TxnOutcome.TXN_OUTCOME_OCC_CONFLICT,
                                        0,
                                        conflict.reason());
                        case TxnResult.AbortResult aborted ->
                                terminal(txn, TxnOutcome.TXN_OUTCOME_ABORTED, 0, aborted.reason());
                        case TxnResult.OutcomeUnknown ignored -> throw new IllegalStateException();
                    };
            byte[] key = outcomeKey(recoveryId);
            try {
                byte[] bytes = OUTCOME_MAPPER.writeValueAsBytes(record);
                if (outcomeMetastore.compareAndSwap(
                                List.of(new Precondition.NotExists(key)),
                                List.of(new Mutation.Put(key, bytes)))
                        || outcomeMetastore
                                .get(key)
                                .map(stored -> sameOutcome(stored, record))
                                .orElse(false)) {
                    recoverableTxns.remove(recoveryId, txn);
                    return toResult(record.response(), txnId, commit);
                }
            } catch (IOException | RuntimeException e) {
                log.warn("Could not persist ordinary transaction outcome", e);
            }
            return unknownOutcome();
        }
    }

    private TxnResult finishOnExecutor(RecoverableTxn txn, boolean commit) {
        long txnId = txn.handle.txnId();
        var stub =
                executorStubs
                        .get(txn.executor)
                        .withDeadlineAfter(grpcTimeoutSeconds, TimeUnit.SECONDS);
        try {
            if (commit) {
                var response =
                        stub.commitTxn(
                                CommitTxnRequest.newBuilder()
                                        .setTxnId(txnId)
                                        .setRecoveryId(txn.handle.recoveryId())
                                        .build());
                return switch (response.getOutcome()) {
                    case TXN_OUTCOME_COMMITTED -> new TxnResult.CommitOk(response.getCommitTs());
                    case TXN_OUTCOME_OCC_CONFLICT ->
                            new TxnResult.CommitConflict(response.getConflictReason());
                    case TXN_OUTCOME_ABORTED ->
                            new TxnResult.AbortResult(txnId, response.getConflictReason());
                    default -> unknownOutcome();
                };
            }
            var response =
                    stub.abortTxn(
                            AbortTxnRequest.newBuilder()
                                    .setTxnId(txnId)
                                    .setRecoveryId(txn.handle.recoveryId())
                                    .build());
            return switch (response.getOutcome()) {
                case TXN_OUTCOME_ABORTED -> new TxnResult.AbortResult(txnId, response.getReason());
                case TXN_OUTCOME_COMMITTED ->
                        new TxnResult.AlreadyCommitted(response.getCommitTs());
                default -> unknownOutcome();
            };
        } catch (RuntimeException e) {
            log.warn("Ordinary transaction terminal RPC failed for txnId={}", txnId, e);
            return unknownOutcome();
        }
    }

    @Override
    public QueryTxnOutcomeResponse queryTxnOutcome(String recoveryId, Principal principal) {
        Owner owner = Owner.from(principal);
        if (owner != null && outcomeMetastore != null && validRecoveryId(recoveryId)) {
            try {
                var data = outcomeMetastore.get(outcomeKey(recoveryId));
                if (data.isPresent()) {
                    var record = OUTCOME_MAPPER.readValue(data.get(), TerminalOutcome.class);
                    if (owner.equals(record.owner())) return record.response();
                }
            } catch (IOException | RuntimeException e) {
                log.warn("Could not read ordinary transaction outcome", e);
            }
        }
        return QueryTxnOutcomeResponse.newBuilder()
                .setOutcome(TxnOutcome.TXN_OUTCOME_UNKNOWN)
                .setReason(unknownOutcome().reason())
                .build();
    }

    private static boolean validRecoveryId(String recoveryId) {
        return recoveryId.matches("[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}");
    }

    private static byte[] outcomeKey(String recoveryId) {
        return ("/ordinary_txn_outcome/" + recoveryId).getBytes(StandardCharsets.UTF_8);
    }

    private static boolean sameOutcome(byte[] bytes, TerminalOutcome record) {
        try {
            return record.equals(OUTCOME_MAPPER.readValue(bytes, TerminalOutcome.class));
        } catch (IOException e) {
            return false;
        }
    }

    private static TerminalOutcome terminal(
            RecoverableTxn txn, TxnOutcome outcome, long ts, String reason) {
        return new TerminalOutcome(
                txn.owner,
                txn.handle.tableIds(),
                txn.executor,
                txn.handle.txnId(),
                outcome,
                ts,
                reason);
    }

    private static TxnResult.OutcomeUnknown unknownOutcome() {
        return new TxnResult.OutcomeUnknown("Transaction outcome is unknown");
    }

    private static TxnResult toResult(
            QueryTxnOutcomeResponse response, long txnId, boolean commit) {
        if (response.getTxnId() != txnId) return unknownOutcome();
        return switch (response.getOutcome()) {
            case TXN_OUTCOME_COMMITTED ->
                    commit
                            ? new TxnResult.CommitOk(response.getCommitTs())
                            : new TxnResult.AlreadyCommitted(response.getCommitTs());
            case TXN_OUTCOME_ABORTED -> new TxnResult.AbortResult(txnId, response.getReason());
            case TXN_OUTCOME_OCC_CONFLICT -> new TxnResult.CommitConflict(response.getReason());
            default -> unknownOutcome();
        };
    }

    @Override
    public BatchHandle beginBatch(String tableId, String batchId, int expectedShardCount) {
        log.info(
                "beginBatch: tableId={} batchId={} expectedShardCount={}",
                tableId,
                batchId,
                expectedShardCount);

        if (expectedShardCount <= 0) {
            throw new IllegalArgumentException("expectedShardCount must be positive");
        }
        if (expectedShardCount > 1
                && routingCoordinator instanceof InMemoryRoutingCoordinator routing
                && routing.usesRouteAuthority(outcomeMetastore)) {
            var shards =
                    java.util.stream.IntStream.range(0, expectedShardCount)
                            .mapToObj(ShardId::new)
                            .collect(java.util.stream.Collectors.toSet());
            var snapshot = routing.lookupVersionedOwners(shards);
            var assignments = new HashMap<Integer, String>();
            var epochs = new HashMap<Integer, Long>();
            snapshot.routes()
                    .forEach(
                            (shard, owner) -> {
                                if (!owner.assigned()
                                        || !executorStubs.containsKey(
                                                owner.assignment().executorId())) {
                                    throw new IllegalStateException(
                                            "Batch requires all participants to be assigned");
                                }
                                assignments.put(shard.value(), owner.assignment().executorId());
                                epochs.put(shard.value(), owner.assignment().epoch().value());
                            });
            return registerStagedBatch(
                    new BatchHandle(
                            batchId,
                            tableId,
                            expectedShardCount,
                            assignments,
                            System.currentTimeMillis(),
                            epochs,
                            snapshot.version()));
        }
        Map<Integer, String> shardAssignments =
                resolveShardAssignments(tableId, expectedShardCount);
        if (shardAssignments.size() != expectedShardCount
                || !executorStubs.keySet().containsAll(shardAssignments.values())) {
            throw new IllegalStateException("Batch requires all participants to be assigned");
        }

        if (expectedShardCount > 1 && stagedDecisionsEnabled()) {
            Map<Integer, Long> epochs = new HashMap<>();
            shardAssignments.forEach(
                    (id, executor) -> {
                        var owner =
                                routingCoordinator.lookupOwner(
                                        new io.github.rawwise.backend.routing.ShardId(id));
                        if (!owner.assigned()
                                || !executor.equals(owner.assignment().executorId())) {
                            throw new IllegalStateException(
                                    "Batch routing changed during registration");
                        }
                        epochs.put(id, owner.assignment().epoch().value());
                    });
            var handle =
                    new BatchHandle(
                            batchId,
                            tableId,
                            expectedShardCount,
                            shardAssignments,
                            System.currentTimeMillis(),
                            epochs);
            return registerStagedBatch(handle);
        }

        BeginBatchRequest request =
                BeginBatchRequest.newBuilder()
                        .setBatchId(batchId)
                        .setTableId(tableId)
                        .setExpectedShardCount(expectedShardCount)
                        .build();

        Map<Integer, String> responseAssignments = new HashMap<>();
        for (var entry : shardAssignments.entrySet()) {
            String nodeId = entry.getValue();
            TxnCoordinatorServiceGrpc.TxnCoordinatorServiceBlockingStub stub =
                    executorStubs.get(nodeId);
            if (stub != null) {
                try {
                    BeginBatchResponse response =
                            stub.withDeadlineAfter(grpcTimeoutSeconds, TimeUnit.SECONDS)
                                    .beginBatch(request);
                    responseAssignments.putAll(response.getShardAssignmentsMap());
                } catch (Exception e) {
                    throw new IllegalStateException(
                            "Participant registration failed for batch="
                                    + batchId
                                    + ", node="
                                    + nodeId,
                            e);
                }
            }
        }

        Map<Integer, String> mergedAssignments = new HashMap<>(shardAssignments);
        mergedAssignments.putAll(responseAssignments);

        BatchHandle handle =
                new BatchHandle(
                        batchId,
                        tableId,
                        expectedShardCount,
                        mergedAssignments,
                        System.currentTimeMillis());
        if (routingCoordinator instanceof InMemoryRoutingCoordinator routing
                && routing.hasRouteAuthority()) {
            handle = registerStagedBatch(handle);
        } else {
            activeBatches.put(batchId, handle);
        }

        log.info("beginBatch: batchId={} shardAssignments={}", batchId, mergedAssignments);
        return handle;
    }

    @Override
    public TxnResult commitBatch(String batchId) {
        BatchHandle handle = activeBatches.get(batchId);
        if (stagedDecisionsEnabled() && (handle == null || !handle.routingEpochs().isEmpty())) {
            return decideStagedBatch(batchId, handle, true);
        }
        if (handle == null) {
            log.warn("commitBatch: unknown batchId={}", batchId);
            return new TxnResult.CommitConflict("Unknown batchId: " + batchId);
        }

        log.info(
                "commitBatch: batchId={} tableId={} expectedShardCount={}",
                batchId,
                handle.tableId(),
                handle.expectedShardCount());

        String idempotencyKey = batchId;
        boolean storesConfigured = commitLedgerStore != null && globalCommitMarkerStore != null;

        if (handle.expectedShardCount() > 1 || handle.shardAssignments().size() > 1) {
            // A global ledger does not prevent participants from publishing partial raw values.
            activeBatches.remove(batchId);
            return new TxnResult.CommitConflict(
                    "Cross-shard atomic visibility is unavailable; batch commit rejected");
        }

        if (storesConfigured) {
            TxnResult earlyResult = createInitialLedgerOrFail(handle, idempotencyKey);
            if (earlyResult != null) {
                activeBatches.remove(batchId);
                return earlyResult;
            }
            try {
                commitLedgerStore.updateState(idempotencyKey, BatchState.SHARDS_PREPARED);
            } catch (Exception e) {
                log.error(
                        "commitBatch: batchId={} failed to transition to SHARDS_PREPARED: {}",
                        batchId,
                        e.getMessage(),
                        e);
                activeBatches.remove(batchId);
                return new TxnResult.CommitConflict(
                        "Ledger state transition failed: " + e.getMessage());
            }
        }

        if (handle.shardAssignments().size() < handle.expectedShardCount()) {
            // Committing a subset would publish a partial batch as globally successful.
            log.warn(
                    "commitBatch: batchId={} only {} of {} shards are routed",
                    batchId,
                    handle.shardAssignments().size(),
                    handle.expectedShardCount());
            activeBatches.remove(batchId);
            return new TxnResult.CommitConflict(
                    "Only "
                            + handle.shardAssignments().size()
                            + " of "
                            + handle.expectedShardCount()
                            + " shards are routed; batch is not committable");
        }

        boolean allSuccess = true;
        String conflictReason = "";
        long commitTs = 0;
        List<ShardRef> shardRefs = new ArrayList<>();

        for (var entry : handle.shardAssignments().entrySet()) {
            int shardId = entry.getKey();
            String nodeId = entry.getValue();

            TxnCoordinatorServiceGrpc.TxnCoordinatorServiceBlockingStub stub =
                    executorStubs.get(nodeId);
            if (stub == null) {
                log.warn("commitBatch: no stub for nodeId={}", nodeId);
                allSuccess = false;
                conflictReason = "No gRPC stub for node: " + nodeId;
                continue;
            }

            CommitBatchRequest request =
                    CommitBatchRequest.newBuilder()
                            .setBatchId(batchId)
                            .setTableId(handle.tableId())
                            .setIdempotencyKey(idempotencyKey)
                            .setExpectedShardCount(handle.expectedShardCount())
                            .build();

            try {
                CommitBatchResponse response =
                        stub.withDeadlineAfter(grpcTimeoutSeconds, TimeUnit.SECONDS)
                                .commitBatch(request);
                if (!response.getSuccess()) {
                    allSuccess = false;
                    conflictReason = response.getConflictReason();
                    log.warn(
                            "commitBatch: shardId={} nodeId={} failed: {}",
                            shardId,
                            nodeId,
                            conflictReason);
                } else {
                    commitTs = Math.max(commitTs, response.getCommitTs());
                    shardRefs.add(buildShardRef(shardId, response.getCommitTs()));
                }
            } catch (Exception e) {
                log.error(
                        "commitBatch: shardId={} nodeId={} gRPC error: {}",
                        shardId,
                        nodeId,
                        e.getMessage());
                allSuccess = false;
                conflictReason = "gRPC error: " + e.getMessage();
            }
        }

        TxnResult result;
        if (allSuccess) {
            if (storesConfigured) {
                try {
                    commitLedgerStore.updateState(idempotencyKey, BatchState.DATA_DURABLE);
                } catch (Exception e) {
                    log.error(
                            "commitBatch: batchId={} failed to transition to DATA_DURABLE: {}",
                            batchId,
                            e.getMessage(),
                            e);
                    activeBatches.remove(batchId);
                    return new TxnResult.CommitConflict(
                            "Ledger data durable transition failed: " + e.getMessage());
                }
                result = createGlobalMarkerAndCommit(handle, idempotencyKey, commitTs, shardRefs);
            } else {
                log.info(
                        "commitBatch: batchId={} COMMITTED commitTs={} (ledger/marker stores not configured)",
                        handle.batchId(),
                        commitTs);
                result = new TxnResult.CommitOk(commitTs);
            }
        } else {
            // A node may have committed before returning a failure or losing its response.
            // Preserve SHARDS_PREPARED until recovery has authoritative participant evidence.
            log.warn("commitBatch: batchId={} needs recovery: {}", batchId, conflictReason);
            result = new TxnResult.CommitConflict(conflictReason);
        }

        activeBatches.remove(batchId);
        return result;
    }

    @Override
    public TxnResult abortBatch(String batchId) {
        BatchHandle handle = activeBatches.get(batchId);
        if (stagedDecisionsEnabled() && (handle == null || !handle.routingEpochs().isEmpty())) {
            return decideStagedBatch(batchId, handle, false);
        }
        if (handle == null) {
            log.warn("abortBatch: unknown batchId={}", batchId);
            return new TxnResult.AbortResult(0, "Unknown batchId: " + batchId);
        }

        log.info("abortBatch: batchId={}", batchId);

        for (var entry : handle.shardAssignments().entrySet()) {
            String nodeId = entry.getValue();
            TxnCoordinatorServiceGrpc.TxnCoordinatorServiceBlockingStub stub =
                    executorStubs.get(nodeId);
            if (stub != null) {
                try {
                    AbortBatchRequest request =
                            AbortBatchRequest.newBuilder().setIdempotencyKey(batchId).build();
                    stub.withDeadlineAfter(grpcTimeoutSeconds, TimeUnit.SECONDS)
                            .abortBatch(request);
                } catch (Exception e) {
                    log.warn("abortBatch: nodeId={} gRPC error: {}", nodeId, e.getMessage());
                }
            }
        }

        activeBatches.remove(batchId);
        return new TxnResult.AbortResult(0, "batch aborted: " + batchId);
    }

    @Override
    public RecoveryDecision decideBatchRecovery(String idempotencyKey) {
        log.info("decideBatchRecovery: idempotencyKey={}", idempotencyKey);

        BatchHandle handle = activeBatches.get(idempotencyKey);
        if (stagedDecisionsEnabled() && (handle == null || !handle.routingEpochs().isEmpty())) {
            try {
                var marker = findTerminalStagedDecision(idempotencyKey, handle);
                if (marker.isPresent()) {
                    var decision = marker.orElseThrow();
                    return new RecoveryDecision(
                            decision.isCommitted()
                                    ? RecoveryDecision.DecisionType.ALREADY_COMMITTED
                                    : RecoveryDecision.DecisionType.ALREADY_ABORTED,
                            "durable staged batch decision",
                            decision.isCommitted() ? BatchState.COMMITTED : BatchState.ABORTED);
                }
            } catch (IOException e) {
                log.warn("Could not load staged recovery decision for {}", idempotencyKey, e);
                return new RecoveryDecision(
                        handle == null
                                ? RecoveryDecision.DecisionType.NEEDS_RECOVERY
                                : RecoveryDecision.DecisionType.ACTIVE_BATCH,
                        "staged batch decision could not be resolved",
                        null);
            }
        }
        if (handle != null) {
            return new RecoveryDecision(
                    RecoveryDecision.DecisionType.ACTIVE_BATCH, "active batch in memory", null);
        }

        RecoveryDecision ledgerDecision = decideRecoveryFromLedger(idempotencyKey);
        if (ledgerDecision != null) {
            return ledgerDecision;
        }

        return new RecoveryDecision(
                RecoveryDecision.DecisionType.NEEDS_RECOVERY,
                "No authoritative global ledger; participant-local outcomes cannot decide the batch",
                null);
    }

    private Map<String, String> resolveNodeAssignments(Set<String> tableIds) {
        Map<String, String> assignments = new HashMap<>();
        for (String tableId : tableIds) {
            ShardId shardId = new ShardId(0);
            ShardLookupResult result = routingCoordinator.lookupOwner(shardId);
            if (result != null && result.assignment() != null) {
                assignments.put(tableId, result.assignment().executorId());
            }
        }
        return assignments;
    }

    private Map<Integer, String> resolveShardAssignments(String tableId, int shardCount) {
        Map<Integer, String> assignments = new HashMap<>();
        for (int i = 0; i < shardCount; i++) {
            ShardId shardId = new ShardId(i);
            ShardLookupResult result = routingCoordinator.lookupOwner(shardId);
            if (result != null && result.assignment() != null) {
                assignments.put(i, result.assignment().executorId());
            }
        }
        return assignments;
    }

    private String pickTargetNode(Map<String, String> nodeAssignments) {
        if (nodeAssignments == null || nodeAssignments.isEmpty()) {
            if (!executorStubs.isEmpty()) {
                return executorStubs.keySet().iterator().next();
            }
            return null;
        }
        return nodeAssignments.values().iterator().next();
    }

    private BatchHandle registerStagedBatch(BatchHandle handle) {
        var existing = activeBatches.putIfAbsent(handle.batchId(), handle);
        if (existing == null) return handle;
        synchronized (existing) {
            if (!existing.tableId().equals(handle.tableId())
                    || existing.expectedShardCount() != handle.expectedShardCount()) {
                throw new IllegalStateException(
                        "Batch already registered with a different identity");
            }
            if (existing.shardAssignments().equals(handle.shardAssignments())
                    && existing.routingEpochs().equals(handle.routingEpochs())
                    && Objects.equals(existing.routeVersion(), handle.routeVersion())) {
                return existing;
            }
            var previous = existing.routeVersion();
            var current = handle.routeVersion();
            if (previous != null
                    && current != null
                    && existing.shardAssignments().equals(handle.shardAssignments())
                    && existing.routingEpochs().equals(handle.routingEpochs())
                    && previous.generation().equals(current.generation())
                    && previous.revision() < current.revision()) {
                try {
                    if (loadStagedDecision(handle.batchId(), existing).isEmpty()
                            && activeBatches.replace(handle.batchId(), existing, handle)) {
                        uncertainStagedDecisions.remove(existing);
                        return handle;
                    }
                } catch (IOException e) {
                    throw new IllegalStateException("Cannot confirm previous batch decision", e);
                }
            }
            throw new IllegalStateException(
                    "Batch already registered with a different route snapshot");
        }
    }

    private boolean stagedDecisionsEnabled() {
        return commitLedgerStore != null
                && routingCoordinator instanceof InMemoryRoutingCoordinator routing
                && globalCommitMarkerStore instanceof MetastoreGlobalCommitMarkerStore markers
                && ((routing.supportsLocalAssignmentFence()
                                && markers.usesLocalCasOn(outcomeMetastore))
                        || (routing.usesRouteAuthority(outcomeMetastore)
                                && markers.usesMetastore(outcomeMetastore)));
    }

    private TxnResult decideStagedBatch(String batchId, BatchHandle handle, boolean commit) {
        if (handle == null || handle.routeVersion() == null) {
            return decideStagedBatchInternal(batchId, handle, commit);
        }
        synchronized (handle) {
            var result = decideStagedBatchInternal(batchId, handle, commit);
            if (result instanceof TxnResult.CommitConflict
                    && uncertainStagedDecisions.contains(handle)) {
                return new TxnResult.OutcomeUnknown(
                        "Could not confirm staged decision: " + batchId);
            }
            return result;
        }
    }

    private TxnResult decideStagedBatchInternal(
            String batchId, BatchHandle handle, boolean commit) {
        try {
            var existing = loadStagedDecision(batchId, handle);
            if (existing.isPresent()) return resolvedStagedOutcome(existing.get(), handle);
            if (handle == null) {
                return new TxnResult.CommitConflict("Unknown batchId: " + batchId);
            }
            var refs = new ArrayList<ShardRef>();
            var assignments = new ArrayList<ShardAssignment>();
            for (int shardId : new java.util.TreeSet<>(handle.shardAssignments().keySet())) {
                var owner = requireStagedOwner(handle, shardId);
                assignments.add(owner);
                if (!commit) continue;
                var identity = handle.stageIdentity(shardId);
                var receipt =
                        executorStubs
                                .get(owner.executorId())
                                .withDeadlineAfter(grpcTimeoutSeconds, TimeUnit.SECONDS)
                                .queryBatchShardStage(identity);
                if (!receipt.getShard().equals(identity)
                        || receipt.getWriteSetDigest().size() != 32
                        || !receipt.getInstanceId().matches("batch-shard-[0-9a-f]{64}")) {
                    return new TxnResult.CommitConflict(
                            "Invalid durable shard receipt: " + shardId);
                }
                refs.add(
                        new ShardRef(
                                shardId,
                                shardId,
                                owner.executorId(),
                                Long.toString(owner.epoch().value()),
                                List.of(receipt.getInstanceId()),
                                0,
                                0,
                                0,
                                java.util.HexFormat.of()
                                        .formatHex(receipt.getWriteSetDigest().toByteArray()),
                                ShardStatus.DATA_DURABLE));
            }
            if (commit && refs.size() != handle.expectedShardCount()) {
                return new TxnResult.CommitConflict("Incomplete durable shard set");
            }
            if (commitLedgerStore.load(batchId).isPresent()) {
                return new TxnResult.CommitConflict(
                        "Batch ID already belongs to the legacy ledger");
            }
            long ts =
                    commit
                            ? new io.github.rawwise.engine.txn.clock.MetastoreClockImpl(
                                            outcomeMetastore,
                                            ("/logical_clock/"
                                                            + String.join(
                                                                    "/",
                                                                    parseTableId(handle.tableId())))
                                                    .getBytes(
                                                            java.nio.charset.StandardCharsets
                                                                    .UTF_8),
                                            1)
                                    .next()
                            : 0;
            var candidate = createGlobalCommitMarker(handle, batchId, ts, refs);
            var marker = commit ? candidate : candidate.withState(MarkerState.ABORTED);
            if (handle.routeVersion() != null) {
                return publishVersionedDecision(marker, handle, commit);
            }
            var routing = (InMemoryRoutingCoordinator) routingCoordinator;
            var markers = (MetastoreGlobalCommitMarkerStore) globalCommitMarkerStore;
            var noAuthority =
                    new Precondition.NotExists(
                            io.github.rawwise.backend.routing.AuthoritativeRouteVersion.key());
            if (!routing.publishUnderLocalAssignments(
                    assignments, () -> markers.create(marker, noAuthority))) {
                var decided = loadStagedDecision(batchId, handle);
                return decided.isPresent()
                        ? stagedOutcome(decided.get(), handle)
                        : new TxnResult.CommitConflict(
                                "Local route authority is no longer valid: " + batchId);
            }
            activeBatches.remove(batchId, handle);
            return commit
                    ? new TxnResult.CommitOk(ts)
                    : new TxnResult.AbortResult(0, "batch aborted: " + batchId);
        } catch (Exception e) {
            log.warn("Could not confirm staged batch decision: {}", batchId, e);
            return new TxnResult.CommitConflict(
                    "Staged batch decision unavailable: " + e.getMessage());
        }
    }

    private Optional<GlobalCommitMarker> loadStagedDecision(String batchId, BatchHandle handle)
            throws IOException {
        if (handle == null || handle.routingEpochs().isEmpty()) {
            return globalCommitMarkerStore.load(batchId);
        }
        String tableId = String.join(".", parseTableId(handle.tableId()));
        return ((MetastoreGlobalCommitMarkerStore) globalCommitMarkerStore)
                .loadForTable(tableId, batchId)
                .filter(
                        marker ->
                                tableId.equals(marker.tableId())
                                        && batchId.equals(marker.batchId()));
    }

    private TxnResult publishVersionedDecision(
            GlobalCommitMarker marker, BatchHandle handle, boolean commit) throws IOException {
        var markers = (MetastoreGlobalCommitMarkerStore) globalCommitMarkerStore;
        try {
            if (markers.create(marker, handle.routeVersion().condition())) {
                finishStagedDecision(handle);
                return commit
                        ? new TxnResult.CommitOk(marker.commitTs())
                        : new TxnResult.AbortResult(0, "batch aborted: " + marker.batchId());
            }
        } catch (IOException e) {
            uncertainStagedDecisions.add(handle);
            log.warn("Staged batch publication outcome is unknown: {}", marker.batchId(), e);
        }
        var existing = loadStagedDecision(marker.batchId(), handle);
        if (existing.isPresent()) return resolvedStagedOutcome(existing.get(), handle);
        return new TxnResult.CommitConflict("Batch route version changed: " + marker.batchId());
    }

    private void finishStagedDecision(BatchHandle handle) {
        activeBatches.remove(handle.batchId(), handle);
        uncertainStagedDecisions.remove(handle);
    }

    private TxnResult resolvedStagedOutcome(GlobalCommitMarker marker, BatchHandle handle) {
        var result = stagedOutcome(marker, handle);
        if (handle != null
                && handle.routeVersion() != null
                && !(result instanceof TxnResult.CommitConflict)) finishStagedDecision(handle);
        return result;
    }

    private ShardAssignment requireStagedOwner(BatchHandle handle, int id) {
        var current = routingCoordinator.lookupOwner(new ShardId(id));
        if (!current.assigned()
                || !current.assignment().executorId().equals(handle.shardAssignments().get(id))
                || current.assignment().epoch().value() != handle.routingEpochs().get(id)) {
            throw new IllegalStateException("Batch shard routing changed: " + id);
        }
        return current.assignment();
    }

    private TxnResult stagedOutcome(GlobalCommitMarker marker, BatchHandle handle) {
        if (!marker.batchId().equals(marker.idempotencyKey())
                || (handle != null
                        && !marker.tableId()
                                .equals(String.join(".", parseTableId(handle.tableId()))))) {
            return new TxnResult.CommitConflict("Batch identity does not match durable decision");
        }
        return switch (marker.state()) {
            case COMMITTED -> new TxnResult.AlreadyCommitted(marker.commitTs());
            case ABORTED -> new TxnResult.AbortResult(0, "batch aborted: " + marker.batchId());
            default ->
                    new TxnResult.CommitConflict(
                            "Batch decision is not final: " + marker.batchId());
        };
    }

    // ===== CommitLedger + GlobalCommitMarker integration =====

    /**
     * Create CommitLedger (OPEN) and save to Metastore BEFORE shards commit.
     *
     * <p>This ensures that if the Server crashes after shards are committed but before
     * GlobalCommitMarker is created, the CommitLedger allows crash recovery to identify the
     * already-committed shards.
     *
     * @return null if ledger created successfully (continue with commit flow), or a TxnResult if an
     *     early return is needed (already committed, conflict, error)
     */
    private TxnResult createInitialLedgerOrFail(BatchHandle handle, String idempotencyKey) {
        try {
            LeaseInfo lease = createLeaseInfo();
            CommitLedger ledger =
                    CommitLedger.open(
                            idempotencyKey,
                            handle.batchId(),
                            handle.tableId(),
                            handle.expectedShardCount(),
                            0L,
                            lease);

            if (!commitLedgerStore.save(ledger)) {
                Optional<CommitLedger> existing = commitLedgerStore.load(idempotencyKey);
                if (existing.isPresent() && existing.get().state() == BatchState.COMMITTED) {
                    log.info(
                            "commitBatch: batchId={} already committed (ledger exists)",
                            handle.batchId());
                    return new TxnResult.AlreadyCommitted(existing.get().commitTs());
                }
                log.warn(
                        "commitBatch: batchId={} ledger already exists, state={}",
                        handle.batchId(),
                        existing.map(l -> l.state().toString()).orElse("unknown"));
                return new TxnResult.CommitConflict(
                        "Batch ledger already exists for idempotencyKey=" + idempotencyKey);
            }
            return null;
        } catch (Exception e) {
            log.error(
                    "commitBatch: batchId={} ledger creation failed: {}",
                    handle.batchId(),
                    e.getMessage(),
                    e);
            return new TxnResult.CommitConflict("Ledger creation failed: " + e.getMessage());
        }
    }

    /**
     * Create GlobalCommitMarker (CAS NotExists) and transition ledger to COMMITTED.
     *
     * <p>This method is called AFTER all shards have successfully committed. It:
     *
     * <ol>
     *   <li>Creates GlobalCommitMarker via CAS (precondition: NotExists)
     *   <li>Transitions CommitLedger to GLOBAL_MARKER_COMMITTED (point of no return)
     *   <li>Transitions CommitLedger to COMMITTED
     * </ol>
     */
    private TxnResult createGlobalMarkerAndCommit(
            BatchHandle handle, String idempotencyKey, long commitTs, List<ShardRef> shardRefs) {
        try {
            GlobalCommitMarker marker =
                    createGlobalCommitMarker(handle, idempotencyKey, commitTs, shardRefs);
            boolean markerCreated = globalCommitMarkerStore.create(marker);
            if (!markerCreated) {
                Optional<GlobalCommitMarker> existingMarker =
                        globalCommitMarkerStore.load(handle.batchId());
                if (existingMarker.isEmpty()
                        || !existingMarker.get().isCommitted()
                        || !idempotencyKey.equals(existingMarker.get().idempotencyKey())
                        || !String.join(".", parseTableId(handle.tableId()))
                                .equals(existingMarker.get().tableId())
                        || !shardRefs.equals(existingMarker.get().shards())) {
                    return new TxnResult.CommitConflict(
                            "Global marker not confirmed; durable shard outcomes require recovery");
                }
            }

            CommitLedger ledger =
                    commitLedgerStore.updateState(
                            idempotencyKey, BatchState.GLOBAL_MARKER_COMMITTED);
            ledger = commitLedgerStore.updateState(idempotencyKey, BatchState.COMMITTED);

            log.info(
                    "commitBatch: batchId={} COMMITTED commitTs={} ledgerState={}",
                    handle.batchId(),
                    commitTs,
                    ledger.state());
            return new TxnResult.CommitOk(commitTs);
        } catch (Exception e) {
            log.error(
                    "commitBatch: batchId={} marker/commit finalization failed: {}",
                    handle.batchId(),
                    e.getMessage(),
                    e);
            return new TxnResult.CommitConflict("Batch finalization failed: " + e.getMessage());
        }
    }

    /**
     * Decide recovery action from CommitLedger.
     *
     * @return recovery decision, or null if no ledger found
     */
    private RecoveryDecision decideRecoveryFromLedger(String idempotencyKey) {
        if (commitLedgerStore == null) {
            return null;
        }
        try {
            Optional<CommitLedger> optLedger = commitLedgerStore.load(idempotencyKey);
            if (optLedger.isEmpty()) {
                return null;
            }
            CommitLedger ledger = optLedger.get();
            BatchState state = ledger.state();
            log.info(
                    "decideBatchRecovery: idempotencyKey={} ledger state={}",
                    idempotencyKey,
                    state);

            return switch (state) {
                case OPEN, SHARDS_PREPARED ->
                        new RecoveryDecision(
                                RecoveryDecision.DecisionType.NEEDS_RECOVERY,
                                "abort: " + state,
                                state);
                case DATA_DURABLE, GLOBAL_MARKER_COMMITTED, PUBLISHING ->
                        new RecoveryDecision(
                                RecoveryDecision.DecisionType.NEEDS_RECOVERY,
                                "continue-commit: " + state,
                                state);
                case COMMITTED, ACKED ->
                        new RecoveryDecision(
                                RecoveryDecision.DecisionType.ALREADY_COMMITTED,
                                "ledger state: " + state,
                                state);
                case ABORTED ->
                        new RecoveryDecision(
                                RecoveryDecision.DecisionType.ALREADY_ABORTED,
                                "ledger state: " + state,
                                state);
                case FAILED_NEEDS_RECOVERY ->
                        new RecoveryDecision(
                                RecoveryDecision.DecisionType.NEEDS_RECOVERY,
                                "failed: " + state,
                                state);
            };
        } catch (Exception e) {
            log.warn(
                    "decideBatchRecovery: idempotencyKey={} ledger load failed: {}",
                    idempotencyKey,
                    e.getMessage());
            return new RecoveryDecision(
                    RecoveryDecision.DecisionType.NEEDS_RECOVERY,
                    "Ledger unavailable: " + e.getMessage(),
                    null);
        }
    }

    private ShardRef buildShardRef(int shardId, long commitTs) {
        // dataRefs are currently empty; pending Node-side CommitBatchResponse to populate
        // dataRefs/rowCount/digest fields
        return new ShardRef(
                shardId,
                shardId,
                "",
                String.valueOf(commitTs),
                List.of(),
                0L,
                commitTs,
                commitTs,
                "",
                ShardStatus.PUBLISHED);
    }

    private GlobalCommitMarker createGlobalCommitMarker(
            BatchHandle handle, String idempotencyKey, long commitTs, List<ShardRef> shardRefs) {
        String[] parts = parseTableId(handle.tableId());
        long now = System.currentTimeMillis();
        return new GlobalCommitMarker(
                "v1",
                parts[0],
                parts[1],
                parts[2],
                handle.batchId(),
                commitTs,
                commitTs,
                0L,
                0,
                MarkerState.COMMITTED,
                now,
                now,
                new WriterInfo("server", "driver", handle.batchId()),
                shardRefs,
                "",
                idempotencyKey,
                0L);
    }

    private LeaseInfo createLeaseInfo() {
        long now = System.currentTimeMillis();
        return new LeaseInfo("server-driver", now + LEASE_DURATION_MS, 1L);
    }

    /**
     * Parse tableId into [catalog, database, table] components.
     *
     * <p>Supported formats:
     *
     * <ul>
     *   <li>"catalog.database.table" (3-segment) → ["catalog", "database", "table"]
     *   <li>"database.table" (2-segment) → [DEFAULT_CATALOG, "database", "table"]
     *   <li>"table" (1-segment) → [DEFAULT_CATALOG, DEFAULT_DATABASE, "table"]
     * </ul>
     */
    private String[] parseTableId(String tableId) {
        String[] parts = tableId.split("\\.");
        return switch (parts.length) {
            case 1 -> new String[] {DEFAULT_CATALOG, DEFAULT_DATABASE, parts[0]};
            case 2 -> new String[] {DEFAULT_CATALOG, parts[0], parts[1]};
            default -> new String[] {parts[0], parts[1], parts[2]};
        };
    }

    /**
     * Recover a batch transaction by idempotency key. Returns the recovery decision for the batch.
     */
    public io.github.rawwise.backend.server.txn.RecoveryDecision recoverBatch(
            String idempotencyKey) {
        log.info("recoverBatch: idempotencyKey={}", idempotencyKey);
        try {
            var status = queryBatchStatus(idempotencyKey);
            if (status != null) {
                String state = status.state();
                if ("COMMITTED".equals(state)) {
                    return new io.github.rawwise.backend.server.txn.RecoveryDecision(
                            io.github.rawwise.backend.server.txn.RecoveryDecision.DecisionType
                                    .ALREADY_COMMITTED,
                            "idempotencyKey=" + idempotencyKey + " commitTs=" + status.commitTs(),
                            io.github.rawwise.engine.txn.ingest.BatchState.COMMITTED);
                }
                if ("ABORTED".equals(state)) {
                    return new io.github.rawwise.backend.server.txn.RecoveryDecision(
                            io.github.rawwise.backend.server.txn.RecoveryDecision.DecisionType
                                    .ALREADY_ABORTED,
                            "idempotencyKey=" + idempotencyKey,
                            io.github.rawwise.engine.txn.ingest.BatchState.ABORTED);
                }
                if ("OPEN".equals(state) || "SHARDS_PREPARED".equals(state)) {
                    return new RecoveryDecision(
                            RecoveryDecision.DecisionType.NEEDS_RECOVERY,
                            "Shard outcomes must be reconciled before deciding " + idempotencyKey,
                            BatchState.valueOf(state));
                }
                if ("DATA_DURABLE".equals(state)
                        || "GLOBAL_MARKER_COMMITTED".equals(state)
                        || "PUBLISHING".equals(state)) {
                    CommitLedger ledger = commitLedgerStore.load(idempotencyKey).orElseThrow();
                    Optional<GlobalCommitMarker> marker =
                            globalCommitMarkerStore == null
                                    ? Optional.empty()
                                    : globalCommitMarkerStore.load(ledger.batchId());
                    if (marker.isEmpty()
                            || !marker.get().isCommitted()
                            || !idempotencyKey.equals(marker.get().idempotencyKey())
                            || !String.join(".", parseTableId(ledger.tableId()))
                                    .equals(marker.get().tableId())
                            || marker.get().shards().size() != ledger.expectedShardCount()
                            || marker.get().shards().stream()
                                            .map(ShardRef::shardId)
                                            .distinct()
                                            .count()
                                    != ledger.expectedShardCount()) {
                        return new RecoveryDecision(
                                RecoveryDecision.DecisionType.NEEDS_RECOVERY,
                                "Missing matching global commit evidence for " + idempotencyKey,
                                BatchState.valueOf(state));
                    }
                    if (ledger.state() == BatchState.DATA_DURABLE) {
                        commitLedgerStore.updateState(
                                idempotencyKey, BatchState.GLOBAL_MARKER_COMMITTED);
                    }
                    commitLedgerStore.completeCommit(
                            idempotencyKey, marker.get().txnId(), marker.get().commitTs());
                    log.info(
                            "recoverBatch: committed durable ledger idempotencyKey={} state={}",
                            idempotencyKey,
                            state);
                    return new io.github.rawwise.backend.server.txn.RecoveryDecision(
                            io.github.rawwise.backend.server.txn.RecoveryDecision.DecisionType
                                    .ALREADY_COMMITTED,
                            "idempotencyKey="
                                    + idempotencyKey
                                    + " committed during recovery (was "
                                    + state
                                    + ")",
                            io.github.rawwise.engine.txn.ingest.BatchState.COMMITTED);
                }
            }
            // No state found - batch was never started or completed
            return new io.github.rawwise.backend.server.txn.RecoveryDecision(
                    io.github.rawwise.backend.server.txn.RecoveryDecision.DecisionType
                            .NEEDS_RECOVERY,
                    "idempotencyKey=" + idempotencyKey + " no state found",
                    null);
        } catch (Exception e) {
            log.error(
                    "recoverBatch failed for idempotencyKey={}: {}",
                    idempotencyKey,
                    e.getMessage(),
                    e);
            return new io.github.rawwise.backend.server.txn.RecoveryDecision(
                    io.github.rawwise.backend.server.txn.RecoveryDecision.DecisionType
                            .NEEDS_RECOVERY,
                    "idempotencyKey=" + idempotencyKey + " error: " + e.getMessage(),
                    null);
        }
    }

    public record BatchStatus(String state, long commitTs) {}

    public BatchStatus queryBatchStatus(String idempotencyKey) {
        if (commitLedgerStore == null) {
            return null;
        }
        try {
            Optional<CommitLedger> ledger = commitLedgerStore.load(idempotencyKey);
            if (ledger.isPresent()) {
                CommitLedger l = ledger.get();
                return new BatchStatus(l.state().name(), l.commitTs());
            }
            if (stagedDecisionsEnabled()) {
                return findTerminalStagedDecision(idempotencyKey, activeBatches.get(idempotencyKey))
                        .map(m -> new BatchStatus(m.state().name(), m.commitTs()))
                        .orElse(null);
            }
        } catch (Exception e) {
            log.warn("queryBatchStatus failed for {}: {}", idempotencyKey, e.getMessage());
        }
        return null;
    }

    private Optional<GlobalCommitMarker> findTerminalStagedDecision(
            String batchId, BatchHandle handle) throws IOException {
        if (handle != null && handle.routeVersion() != null) {
            synchronized (handle) {
                var decision = readTerminalStagedDecision(batchId, handle);
                if (decision.isPresent()) finishStagedDecision(handle);
                return decision;
            }
        }
        return readTerminalStagedDecision(batchId, handle);
    }

    private Optional<GlobalCommitMarker> readTerminalStagedDecision(
            String batchId, BatchHandle handle) throws IOException {
        return loadStagedDecision(batchId, handle)
                .filter(m -> batchId.equals(m.idempotencyKey()))
                .filter(m -> m.isCommitted() || m.state() == MarkerState.ABORTED);
    }
}
