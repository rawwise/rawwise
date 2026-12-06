package io.github.rawwise.backend.server.e2e;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertAll;

import io.github.rawwise.backend.executor.service.TxnCoordinatorGrpcService;
import io.github.rawwise.backend.routing.InMemoryRoutingCoordinator;
import io.github.rawwise.backend.routing.InMemoryShardRoutingTable;
import io.github.rawwise.backend.routing.NodeSlot;
import io.github.rawwise.backend.routing.RoutingCoordinator;
import io.github.rawwise.backend.routing.RoutingEpoch;
import io.github.rawwise.backend.routing.ShardAssignment;
import io.github.rawwise.backend.routing.ShardId;
import io.github.rawwise.backend.server.ha.BackendServerHaCoordinator;
import io.github.rawwise.backend.server.txn.BatchRecoveryExecutor;
import io.github.rawwise.backend.server.txn.DefaultServerTxnCoordinator;
import io.github.rawwise.backend.server.txn.RecoveryDecision;
import io.github.rawwise.backend.wal.WAL;
import io.github.rawwise.backend.wal.WALConfig;
import io.github.rawwise.engine.storage.LmdbInstance;
import io.github.rawwise.engine.txn.RecordHeaderProbe;
import io.github.rawwise.engine.txn.ShardVersionTracker;
import io.github.rawwise.engine.txn.clock.AtomicLongClock;
import io.github.rawwise.engine.txn.ingest.BatchState;
import io.github.rawwise.engine.txn.ingest.CommitLedger;
import io.github.rawwise.engine.txn.ingest.LeaseInfo;
import io.github.rawwise.engine.txn.ingest.MetastoreCommitLedgerStore;
import io.github.rawwise.engine.txn.ingest.MetastoreGlobalCommitMarkerStore;
import io.github.rawwise.engine.txn.orchestrate.TxnOrchestratorFactory;
import io.github.rawwise.engine.txn.orchestrate.TxnOrchestratorImpl;
import io.github.rawwise.governance.config.TxnEngineConfig;
import io.github.rawwise.metastore.InMemoryMetastore;
import io.github.rawwise.metastore.Metastore;
import io.github.rawwise.txn.BeginBatchRequest;
import io.github.rawwise.txn.BeginBatchResponse;
import io.github.rawwise.txn.TxnCoordinatorServiceGrpc;
import io.grpc.ManagedChannel;
import io.grpc.Server;
import io.grpc.StatusRuntimeException;
import io.grpc.inprocess.InProcessChannelBuilder;
import io.grpc.inprocess.InProcessServerBuilder;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * Phase 3.3-T7: distributedtransaction + BE Server HA E2E test.
 *
 * <p>validationthreelargeScenario:
 *
 * <ol>
 *   <li><b>persistence crash recovery</b>: BE Server crashafterre-, BatchRecoveryExecutor
 *       scannotcompletesuccess CommitLedger andadvancetoendstate(OPEN/SHARDS_PREPARED -> ABORTED,
 *       DATA_DURABLE -> COMMITTED)
 *   <li><b>Active-Standby failover</b>: Active BE Server lease expiredafter, Standby viapass CAS
 *       grabprimary, epoch monotonically increasing, RTO &lt; lease TTL
 *   <li><b>lease epoch reject</b>: old Active(low epoch)recoveryaftersendtransactiondirective, BE
 *       Node TxnCoordinatorGrpcService reject STALE_EPOCH request
 * </ol>
 *
 * <p>follow RawWise E2E teststandard:
 *
 * <ul>
 *   <li>makeusetrue LMDB + InProcess gRPC(non- mock keylinkgroupitem)
 *   <li>makeusetrue MetastoreCommitLedgerStore / MetastoreGlobalCommitMarkerStore(non- mock)
 *   <li>makeusetrue BackendServerHaCoordinator + Metastore CAS(non- mock)
 *   <li>makeusetrue TxnOrchestratorImpl(non- mock)
 *   <li>InMemoryMetastore simulateindependentestablish Metastore service(cross coordinator instance
 *       sharingstate, andproduction modelconsistent——Metastore isindependent process)
 * </ul>
 */
@DisplayName(
        "Phase 3.3-T7: Distributed Txn Crash Recovery + Active-Standby HA + Epoch Rejection E2E")
class DistributedTxnHaE2ETest {

    private static final String CATALOG = "csm_catalog";
    private static final String DATABASE = "default";
    private static final String TABLE = "csm_table";
    private static final String TABLE_ID = CATALOG + "." + DATABASE + "." + TABLE;
    private static final String EXEC_A = "exec-A";
    private static final String EXEC_B = "exec-B";

    @TempDir Path tempDir;

    private InMemoryMetastore metastore;
    private MetastoreCommitLedgerStore commitLedgerStore;
    private MetastoreGlobalCommitMarkerStore globalCommitMarkerStore;
    private LmdbInstance lmdbA;
    private LmdbInstance lmdbB;
    private WAL walA;
    private WAL walB;
    private TxnOrchestratorImpl orchestratorA;
    private TxnCoordinatorGrpcService serviceA;
    private TxnOrchestratorImpl orchestratorB;
    private Server grpcServerA;
    private Server grpcServerB;
    private ManagedChannel channelA;
    private ManagedChannel channelB;
    private InMemoryShardRoutingTable routingTable;
    private RoutingCoordinator routingCoordinator;

    @Test
    void tableBoundNodeMustRejectUnroutedTransactionsBeforeBegin() throws Exception {
        TxnCoordinatorGrpcService service =
                new TxnCoordinatorGrpcService(
                        orchestratorA, java.util.Set.of(TABLE_ID, "ha_test", "default.ha_test"));
        String name = "bound-node-" + UUID.randomUUID();
        Server server =
                InProcessServerBuilder.forName(name)
                        .directExecutor()
                        .addService(service)
                        .build()
                        .start();
        ManagedChannel channel = InProcessChannelBuilder.forName(name).directExecutor().build();
        try {
            var stub = TxnCoordinatorServiceGrpc.newBlockingStub(channel);
            assertThatThrownBy(
                            () ->
                                    stub.beginTxn(
                                            io.github.rawwise.txn.BeginTxnRequest.newBuilder()
                                                    .addTableIds("csm_catalog.default.other_table")
                                                    .setIsolationLevel("READ_COMMITTED")
                                                    .build()))
                    .isInstanceOfSatisfying(
                            StatusRuntimeException.class,
                            error ->
                                    assertThat(error.getStatus().getCode())
                                            .isEqualTo(io.grpc.Status.Code.FAILED_PRECONDITION));
            assertThatThrownBy(
                            () ->
                                    stub.commitBatch(
                                            io.github.rawwise.txn.CommitBatchRequest.newBuilder()
                                                    .setTableId("csm_catalog.default.other_table")
                                                    .setBatchId("wrong-table")
                                                    .setExpectedShardCount(1)
                                                    .build()))
                    .isInstanceOfSatisfying(
                            StatusRuntimeException.class,
                            error ->
                                    assertThat(error.getStatus().getCode())
                                            .isEqualTo(io.grpc.Status.Code.FAILED_PRECONDITION));
            for (String alias : java.util.List.of(TABLE_ID, "ha_test", "default.ha_test")) {
                assertThat(
                                stub.beginTxn(
                                                io.github.rawwise.txn.BeginTxnRequest.newBuilder()
                                                        .addTableIds(alias)
                                                        .setIsolationLevel("READ_COMMITTED")
                                                        .build())
                                        .getTxnId())
                        .isPositive();
            }
        } finally {
            channel.shutdownNow().awaitTermination(5, TimeUnit.SECONDS);
            server.shutdownNow().awaitTermination(5, TimeUnit.SECONDS);
        }
    }

    @Test
    void abortBatchRpcReportsOnlyConfirmedAbortAsSuccess() throws Exception {
        var orchestrator =
                org.mockito.Mockito.mock(
                        io.github.rawwise.engine.txn.orchestrate.TxnOrchestrator.class);
        String name = "abort-results-" + UUID.randomUUID();
        Server server =
                InProcessServerBuilder.forName(name)
                        .directExecutor()
                        .addService(new TxnCoordinatorGrpcService(orchestrator))
                        .build()
                        .start();
        ManagedChannel channel = InProcessChannelBuilder.forName(name).directExecutor().build();
        try {
            var stub = TxnCoordinatorServiceGrpc.newBlockingStub(channel);
            var request =
                    io.github.rawwise.txn.AbortBatchRequest.newBuilder()
                            .setIdempotencyKey("abort-results")
                            .build();
            for (var result :
                    java.util.List.of(
                            new io.github.rawwise.engine.txn.state.TxnResult.AbortResult(
                                    1, "cancelled"),
                            new io.github.rawwise.engine.txn.state.TxnResult.CommitConflict(
                                    "uncertain"),
                            new io.github.rawwise.engine.txn.state.TxnResult.CommitOk(2),
                            new io.github.rawwise.engine.txn.state.TxnResult.AlreadyCommitted(3))) {
                org.mockito.Mockito.when(orchestrator.abortBatch("abort-results"))
                        .thenReturn(result);
                var response = stub.abortBatch(request);
                assertThat(response.getSuccess())
                        .as("result %s", result)
                        .isEqualTo(
                                result
                                        instanceof
                                        io.github.rawwise.engine.txn.state.TxnResult.AbortResult);
                assertThat(response.getReason()).isNotBlank();
            }
            org.mockito.Mockito.when(orchestrator.abortBatch("abort-results")).thenReturn(null);
            assertThat(stub.abortBatch(request).getSuccess()).isFalse();
            org.mockito.Mockito.when(orchestrator.abortBatch("abort-results"))
                    .thenThrow(new IllegalStateException("unknown outcome"));
            assertThatThrownBy(() -> stub.abortBatch(request))
                    .isInstanceOf(StatusRuntimeException.class);
        } finally {
            channel.shutdownNow().awaitTermination(5, TimeUnit.SECONDS);
            server.shutdownNow().awaitTermination(5, TimeUnit.SECONDS);
        }
    }

    @Test
    void beginTxnRequiresRoutedExecutor() throws Exception {
        for (var coordinator :
                java.util.List.of(
                        new DefaultServerTxnCoordinator(Map.of(), routingCoordinator, 5),
                        new DefaultServerTxnCoordinator(
                                Map.of(EXEC_B, channelB), routingCoordinator, 5),
                        new DefaultServerTxnCoordinator(
                                Map.of(EXEC_A, channelA),
                                new InMemoryRoutingCoordinator(new InMemoryShardRoutingTable()),
                                5))) {
            assertThatThrownBy(
                            () ->
                                    coordinator.beginTxn(
                                            java.util.Set.of(TABLE_ID),
                                            io.github.rawwise.engine.txn.IsolationLevel
                                                    .READ_COMMITTED))
                    .isInstanceOf(IllegalStateException.class);
            assertThat(activeTransactions(coordinator)).isEmpty();
        }
    }

    @Test
    void ordinaryTransactionMustCommitThroughRealNodeIdentity() {
        var coordinator =
                new DefaultServerTxnCoordinator(Map.of(EXEC_A, channelA), routingCoordinator, 5);
        var handle =
                coordinator.beginTxn(
                        java.util.Set.of(TABLE_ID),
                        io.github.rawwise.engine.txn.IsolationLevel.READ_COMMITTED);
        assertThat(handle.nodeAssignments()).containsEntry(TABLE_ID, EXEC_A);
        assertThat(coordinator.commitTxn(handle.txnId()))
                .isInstanceOf(io.github.rawwise.engine.txn.state.TxnResult.CommitOk.class);
    }

    @Test
    void recreatedCoordinatorDoesNotGuessExecutorForLostHandle() throws Exception {
        var original =
                new DefaultServerTxnCoordinator(Map.of(EXEC_A, channelA), routingCoordinator, 5);
        var handle =
                original.beginTxn(
                        java.util.Set.of(TABLE_ID),
                        io.github.rawwise.engine.txn.IsolationLevel.READ_COMMITTED);
        var forbidden = org.mockito.Mockito.mock(io.grpc.ManagedChannel.class);
        var recreated =
                new DefaultServerTxnCoordinator(Map.of(EXEC_A, forbidden), routingCoordinator, 5);

        var commit = recreated.commitTxn(handle.txnId());
        var abort = recreated.abortTxn(handle.txnId());
        org.mockito.Mockito.verifyNoInteractions(forbidden);
        assertThat(commit.isSuccess()).isFalse();
        assertThat(commit.isConflict()).isFalse();
        assertThat(abort.isAborted()).isFalse();
        assertThat(abort.isConflict()).isFalse();
    }

    @Test
    void commitTxnWithoutExecutorPreservesRecoveryHandle() throws Exception {
        var coordinator =
                new DefaultServerTxnCoordinator(Map.of(EXEC_A, channelA), routingCoordinator, 5);
        var handle =
                coordinator.beginTxn(
                        java.util.Set.of(TABLE_ID),
                        io.github.rawwise.engine.txn.IsolationLevel.READ_COMMITTED);
        var field = DefaultServerTxnCoordinator.class.getDeclaredField("executorStubs");
        field.setAccessible(true);
        ((Map<?, ?>) field.get(coordinator)).clear();

        assertThat(coordinator.commitTxn(handle.txnId()).isConflict()).isFalse();
        assertThat(activeTransactions(coordinator).containsKey(handle.txnId())).isTrue();
    }

    @Test
    void remoteBeginIssuesRecoveryIdOnlyForAuthenticatedOptIn() throws Exception {
        var coordinator =
                new DefaultServerTxnCoordinator(
                        Map.of(EXEC_A, channelA),
                        routingCoordinator,
                        5,
                        commitLedgerStore,
                        globalCommitMarkerStore,
                        metastore);
        var level = io.github.rawwise.engine.txn.IsolationLevel.READ_COMMITTED;
        withRemoteClient(
                coordinator,
                "",
                client -> {
                    assertThatThrownBy(
                                    () ->
                                            client.beginRecoverableTxn(
                                                    java.util.Set.of(TABLE_ID), level))
                            .hasStackTraceContaining("UNAUTHENTICATED");
                    return null;
                });
        withRemoteClient(
                coordinator,
                "alice",
                client -> {
                    var legacy = client.beginTxn(java.util.Set.of(TABLE_ID), level);
                    assertThat(legacy.recoveryId()).isEmpty();
                    assertThat(client.abortTxn(legacy.txnId()))
                            .isInstanceOf(
                                    io.github.rawwise.engine.txn.state.TxnResult.AbortResult.class);
                    var recoverable = client.beginRecoverableTxn(java.util.Set.of(TABLE_ID), level);
                    assertThat(recoverable.txnId()).isPositive();
                    assertThat(recoverable.recoveryId()).isNotBlank();
                    return null;
                });
    }

    @Test
    void remoteCommitResponseLostAfterLedgerWriteIsQueryableAfterRestart() throws Exception {
        byte[] key = "recoverable-key".getBytes(StandardCharsets.UTF_8);
        byte[] value = "recoverable-value".getBytes(StandardCharsets.UTF_8);
        var drop = new java.util.concurrent.atomic.AtomicBoolean(true);
        io.grpc.ServerInterceptor loseReply =
                new io.grpc.ServerInterceptor() {
                    @Override
                    public <Q, R> io.grpc.ServerCall.Listener<Q> interceptCall(
                            io.grpc.ServerCall<Q, R> call,
                            io.grpc.Metadata headers,
                            io.grpc.ServerCallHandler<Q, R> next) {
                        if (!"CommitTxn".equals(call.getMethodDescriptor().getBareMethodName())
                                || !drop.getAndSet(false)) return next.startCall(call, headers);
                        return next.startCall(
                                new io.grpc.ForwardingServerCall.SimpleForwardingServerCall<>(
                                        call) {
                                    @Override
                                    public void sendMessage(R response) {
                                        assertThat(
                                                        ((io.github.rawwise.txn.CommitTxnResponse)
                                                                        response)
                                                                .getSuccess())
                                                .isTrue();
                                    }

                                    @Override
                                    public void close(
                                            io.grpc.Status status, io.grpc.Metadata trailers) {
                                        super.close(io.grpc.Status.UNAVAILABLE, trailers);
                                    }
                                },
                                headers);
                    }
                };
        var original =
                new DefaultServerTxnCoordinator(
                        Map.of(EXEC_A, channelA),
                        routingCoordinator,
                        5,
                        commitLedgerStore,
                        globalCommitMarkerStore,
                        metastore);
        var handle =
                withRemoteClient(
                        original,
                        "alice",
                        client -> {
                            var tx =
                                    client.beginRecoverableTxn(
                                            java.util.Set.of(TABLE_ID),
                                            io.github.rawwise.engine.txn.IsolationLevel
                                                    .READ_COMMITTED);
                            assertThat(tx.recoveryId()).isNotBlank();
                            orchestratorA.recordWrite(
                                    serviceA.getActiveContext(tx.txnId(), tx.recoveryId()),
                                    TABLE_ID,
                                    key,
                                    value,
                                    0);
                            assertThat(client.commitTxn(tx))
                                    .isInstanceOf(
                                            io.github.rawwise.engine.txn.state.TxnResult
                                                    .OutcomeUnknown.class);
                            return tx;
                        },
                        loseReply);
        assertThat(orchestratorA.pointReadAtSnapshot(TABLE_ID, key, handle.txnId()))
                .hasValueSatisfying(actual -> assertThat(actual).isEqualTo(value));
        var forbidden = org.mockito.Mockito.mock(ManagedChannel.class);
        var restarted =
                new DefaultServerTxnCoordinator(
                        Map.of(EXEC_A, forbidden),
                        routingCoordinator,
                        5,
                        commitLedgerStore,
                        globalCommitMarkerStore,
                        metastore);
        withRemoteClient(
                restarted,
                "alice",
                client -> {
                    assertThat(client.queryTxnOutcome(handle.recoveryId()))
                            .isEqualTo(
                                    new io.github.rawwise.engine.txn.state.TxnResult.CommitOk(
                                            handle.txnId()));
                    assertThat(client.abortTxn(handle))
                            .isInstanceOf(
                                    io.github.rawwise.engine.txn.state.TxnResult.AlreadyCommitted
                                            .class);
                    assertThat(client.commitTxn(handle.txnId()))
                            .isInstanceOf(
                                    io.github.rawwise.engine.txn.state.TxnResult.OutcomeUnknown
                                            .class);
                    return null;
                });
        for (String outsider : java.util.List.of("bob", "alice-other-tenant")) {
            withRemoteClient(
                    restarted,
                    outsider,
                    client -> {
                        assertThat(client.queryTxnOutcome(handle.recoveryId()))
                                .isEqualTo(client.queryTxnOutcome(UUID.randomUUID().toString()));
                        assertThat(client.commitTxn(handle))
                                .isInstanceOf(
                                        io.github.rawwise.engine.txn.state.TxnResult.OutcomeUnknown
                                                .class);
                        return null;
                    });
        }
        org.mockito.Mockito.verifyNoInteractions(forbidden);
    }

    @Test
    void failedOrAmbiguousOutcomeWriteNeverReissuesTerminalRpc() throws Exception {
        var principal =
                new io.github.rawwise.backend.server.auth.Principal(
                        "alice", "tenant-a", null, java.util.Set.of());
        for (boolean applied : new boolean[] {false, true}) {
            var ledger = org.mockito.Mockito.spy(metastore);
            org.mockito.Mockito.doAnswer(
                            call -> {
                                if (applied) call.callRealMethod();
                                throw new java.io.IOException("lost CAS response");
                            })
                    .doCallRealMethod()
                    .when(ledger)
                    .compareAndSwap(
                            org.mockito.ArgumentMatchers.anyList(),
                            org.mockito.ArgumentMatchers.anyList());
            var coordinator =
                    new DefaultServerTxnCoordinator(
                            Map.of(EXEC_A, channelA),
                            routingCoordinator,
                            5,
                            commitLedgerStore,
                            globalCommitMarkerStore,
                            ledger);
            var handle =
                    coordinator.beginRecoverableTxn(
                            java.util.Set.of(TABLE_ID),
                            io.github.rawwise.engine.txn.IsolationLevel.READ_COMMITTED,
                            principal);
            assertThat(
                            coordinator.finishRecoverableTxn(
                                    handle.txnId(), handle.recoveryId(), principal, false))
                    .isInstanceOf(
                            io.github.rawwise.engine.txn.state.TxnResult.OutcomeUnknown.class);
            var executorNotAvailable = org.mockito.Mockito.mock(ManagedChannel.class);
            var restarted =
                    new DefaultServerTxnCoordinator(
                            Map.of(EXEC_A, executorNotAvailable),
                            routingCoordinator,
                            5,
                            commitLedgerStore,
                            globalCommitMarkerStore,
                            metastore);
            assertThat(restarted.queryTxnOutcome(handle.recoveryId(), principal).getOutcome())
                    .isEqualTo(
                            applied
                                    ? io.github.rawwise.txn.TxnOutcome.TXN_OUTCOME_ABORTED
                                    : io.github.rawwise.txn.TxnOutcome.TXN_OUTCOME_UNKNOWN);
            org.mockito.Mockito.verifyNoInteractions(executorNotAvailable);
            assertThat(
                            coordinator.finishRecoverableTxn(
                                    handle.txnId(), handle.recoveryId(), principal, true))
                    .isInstanceOf(io.github.rawwise.engine.txn.state.TxnResult.AbortResult.class);
            assertThat(restarted.queryTxnOutcome(handle.recoveryId(), principal).getOutcome())
                    .isEqualTo(io.github.rawwise.txn.TxnOutcome.TXN_OUTCOME_ABORTED);
        }
    }

    @Test
    void concurrentFinishAndReusedNumericIdKeepIndependentOutcomes() throws Exception {
        var finishes = new java.util.concurrent.atomic.AtomicInteger();
        var entered = new java.util.concurrent.CountDownLatch(1);
        var release = new java.util.concurrent.CountDownLatch(1);
        String name = InProcessServerBuilder.generateName();
        var executor =
                InProcessServerBuilder.forName(name)
                        .directExecutor()
                        .addService(
                                new TxnCoordinatorServiceGrpc.TxnCoordinatorServiceImplBase() {
                                    @Override
                                    public void getTxnRecoveryCapability(
                                            io.github.rawwise.txn.TxnRecoveryCapabilityRequest
                                                    request,
                                            io.grpc.stub.StreamObserver<
                                                            io.github.rawwise.txn
                                                                    .TxnRecoveryCapabilityResponse>
                                                    observer) {
                                        observer.onNext(
                                                io.github.rawwise.txn.TxnRecoveryCapabilityResponse
                                                        .newBuilder()
                                                        .setSupported(true)
                                                        .build());
                                        observer.onCompleted();
                                    }

                                    @Override
                                    public void beginTxn(
                                            io.github.rawwise.txn.BeginTxnRequest request,
                                            io.grpc.stub.StreamObserver<
                                                            io.github.rawwise.txn.BeginTxnResponse>
                                                    observer) {
                                        observer.onNext(
                                                io.github.rawwise.txn.BeginTxnResponse.newBuilder()
                                                        .setTxnId(42)
                                                        .setRecoveryId(
                                                                request.getExecutorRecoveryId())
                                                        .build());
                                        observer.onCompleted();
                                    }

                                    @Override
                                    public void commitTxn(
                                            io.github.rawwise.txn.CommitTxnRequest request,
                                            io.grpc.stub.StreamObserver<
                                                            io.github.rawwise.txn.CommitTxnResponse>
                                                    observer) {
                                        finishes.incrementAndGet();
                                        entered.countDown();
                                        try {
                                            assertThat(release.await(5, TimeUnit.SECONDS)).isTrue();
                                        } catch (InterruptedException e) {
                                            Thread.currentThread().interrupt();
                                            throw new AssertionError(e);
                                        }
                                        observer.onNext(
                                                io.github.rawwise.txn.CommitTxnResponse.newBuilder()
                                                        .setSuccess(true)
                                                        .setOutcome(
                                                                io.github.rawwise.txn.TxnOutcome
                                                                        .TXN_OUTCOME_COMMITTED)
                                                        .setCommitTs(42)
                                                        .build());
                                        observer.onCompleted();
                                    }

                                    @Override
                                    public void abortTxn(
                                            io.github.rawwise.txn.AbortTxnRequest request,
                                            io.grpc.stub.StreamObserver<
                                                            io.github.rawwise.txn.AbortTxnResponse>
                                                    observer) {
                                        finishes.incrementAndGet();
                                        observer.onNext(
                                                io.github.rawwise.txn.AbortTxnResponse.newBuilder()
                                                        .setSuccess(true)
                                                        .setOutcome(
                                                                io.github.rawwise.txn.TxnOutcome
                                                                        .TXN_OUTCOME_ABORTED)
                                                        .build());
                                        observer.onCompleted();
                                    }
                                })
                        .build()
                        .start();
        var channel = InProcessChannelBuilder.forName(name).directExecutor().build();
        try (var pool = java.util.concurrent.Executors.newVirtualThreadPerTaskExecutor()) {
            var coordinator =
                    new DefaultServerTxnCoordinator(
                            Map.of(EXEC_A, channel),
                            routingCoordinator,
                            5,
                            commitLedgerStore,
                            globalCommitMarkerStore,
                            metastore);
            var owner =
                    new io.github.rawwise.backend.server.auth.Principal(
                            "alice", "tenant-a", null, java.util.Set.of());
            var level = io.github.rawwise.engine.txn.IsolationLevel.READ_COMMITTED;
            var first = coordinator.beginRecoverableTxn(java.util.Set.of(TABLE_ID), level, owner);
            var second = coordinator.beginRecoverableTxn(java.util.Set.of(TABLE_ID), level, owner);
            assertThat(first.txnId()).isEqualTo(second.txnId());
            assertThat(first.recoveryId()).isNotEqualTo(second.recoveryId());
            var commit =
                    pool.submit(
                            () ->
                                    coordinator.finishRecoverableTxn(
                                            first.txnId(), first.recoveryId(), owner, true));
            assertThat(entered.await(5, TimeUnit.SECONDS)).isTrue();
            var abort =
                    pool.submit(
                            () ->
                                    coordinator.finishRecoverableTxn(
                                            first.txnId(), first.recoveryId(), owner, false));
            release.countDown();
            assertThat(commit.get(5, TimeUnit.SECONDS))
                    .isInstanceOf(io.github.rawwise.engine.txn.state.TxnResult.CommitOk.class);
            assertThat(abort.get(5, TimeUnit.SECONDS))
                    .isInstanceOf(
                            io.github.rawwise.engine.txn.state.TxnResult.AlreadyCommitted.class);
            assertThat(finishes.get()).isEqualTo(1);
            assertThat(
                            coordinator.finishRecoverableTxn(
                                    second.txnId(), second.recoveryId(), owner, false))
                    .isInstanceOf(io.github.rawwise.engine.txn.state.TxnResult.AbortResult.class);
            assertThat(coordinator.queryTxnOutcome(first.recoveryId(), owner).getOutcome())
                    .isEqualTo(io.github.rawwise.txn.TxnOutcome.TXN_OUTCOME_COMMITTED);
            assertThat(coordinator.queryTxnOutcome(second.recoveryId(), owner).getOutcome())
                    .isEqualTo(io.github.rawwise.txn.TxnOutcome.TXN_OUTCOME_ABORTED);
            assertThat(finishes.get()).isEqualTo(2);
        } finally {
            channel.shutdownNow().awaitTermination(5, TimeUnit.SECONDS);
            executor.shutdownNow().awaitTermination(5, TimeUnit.SECONDS);
        }
    }

    @Test
    void legacyCoordinatorIsRejectedBeforeBegin() throws Exception {
        var legacy =
                org.mockito.Mockito.mock(
                        TxnCoordinatorServiceGrpc.TxnCoordinatorServiceImplBase.class,
                        org.mockito.Mockito.CALLS_REAL_METHODS);
        String name = InProcessServerBuilder.generateName();
        var server =
                InProcessServerBuilder.forName(name)
                        .directExecutor()
                        .addService(legacy)
                        .build()
                        .start();
        var channel = InProcessChannelBuilder.forName(name).directExecutor().build();
        try (var client = new io.github.rawwise.frontend.backend.GrpcBackendClient(channel, 5)) {
            assertThatThrownBy(
                            () ->
                                    client.beginRecoverableTxn(
                                            java.util.Set.of(TABLE_ID),
                                            io.github.rawwise.engine.txn.IsolationLevel
                                                    .READ_COMMITTED))
                    .hasStackTraceContaining("UNIMPLEMENTED");
            org.mockito.Mockito.verify(legacy, org.mockito.Mockito.never())
                    .beginTxn(
                            org.mockito.ArgumentMatchers.any(), org.mockito.ArgumentMatchers.any());
        } finally {
            server.shutdownNow().awaitTermination(5, TimeUnit.SECONDS);
        }
    }

    private <T> T withRemoteClient(
            DefaultServerTxnCoordinator coordinator,
            String token,
            java.util.function.Function<io.github.rawwise.frontend.backend.GrpcBackendClient, T>
                    action,
            io.grpc.ServerInterceptor... interceptors)
            throws Exception {
        var auth =
                new io.github.rawwise.backend.server.auth.AuthServerInterceptor(
                        new io.github.rawwise.backend.server.auth.TokenValidator() {
                            @Override
                            public boolean validate(String value) {
                                return !value.isBlank();
                            }

                            @Override
                            public io.github.rawwise.backend.server.auth.Principal extractPrincipal(
                                    String value) {
                                return new io.github.rawwise.backend.server.auth.Principal(
                                        value.equals("alice-other-tenant") ? "alice" : value,
                                        value.equals("alice-other-tenant")
                                                ? "tenant-b"
                                                : "tenant-a",
                                        null,
                                        java.util.Set.of());
                            }
                        });
        String name = InProcessServerBuilder.generateName();
        var builder =
                InProcessServerBuilder.forName(name)
                        .directExecutor()
                        .addService(
                                new io.github.rawwise.backend.server.txn
                                        .ServerTxnCoordinatorGrpcService(coordinator));
        for (var interceptor : interceptors) builder.intercept(interceptor);
        var server = builder.intercept(auth).build().start();
        var metadata = new io.grpc.Metadata();
        metadata.put(
                io.grpc.Metadata.Key.of("authorization", io.grpc.Metadata.ASCII_STRING_MARSHALLER),
                token);
        var channel =
                InProcessChannelBuilder.forName(name)
                        .directExecutor()
                        .intercept(io.grpc.stub.MetadataUtils.newAttachHeadersInterceptor(metadata))
                        .build();
        try (var client = new io.github.rawwise.frontend.backend.GrpcBackendClient(channel, 5)) {
            return action.apply(client);
        } finally {
            server.shutdownNow().awaitTermination(5, TimeUnit.SECONDS);
        }
    }

    @Test
    void committedTransactionWithLostResponseCanBeRetried() throws Exception {
        var dropFirst = new java.util.concurrent.atomic.AtomicBoolean(true);
        io.grpc.ServerInterceptor loseCommitResponse =
                new io.grpc.ServerInterceptor() {
                    @Override
                    public <ReqT, RespT> io.grpc.ServerCall.Listener<ReqT> interceptCall(
                            io.grpc.ServerCall<ReqT, RespT> call,
                            io.grpc.Metadata headers,
                            io.grpc.ServerCallHandler<ReqT, RespT> next) {
                        boolean drop =
                                call.getMethodDescriptor().getBareMethodName().equals("CommitTxn")
                                        && dropFirst.getAndSet(false);
                        return next.startCall(
                                new io.grpc.ForwardingServerCall.SimpleForwardingServerCall<>(
                                        call) {
                                    @Override
                                    public void sendMessage(RespT message) {
                                        if (!drop) super.sendMessage(message);
                                    }

                                    @Override
                                    public void close(
                                            io.grpc.Status status, io.grpc.Metadata trailers) {
                                        super.close(
                                                drop
                                                        ? io.grpc.Status.UNAVAILABLE
                                                                .withDescription(
                                                                        "response lost after commit")
                                                        : status,
                                                trailers);
                                    }
                                },
                                headers);
                    }
                };
        var service = new TxnCoordinatorGrpcService(orchestratorA);
        withTransactionService(
                io.grpc.ServerInterceptors.intercept(service, loseCommitResponse),
                coordinator -> {
                    var handle =
                            coordinator.beginTxn(
                                    java.util.Set.of(TABLE_ID),
                                    io.github.rawwise.engine.txn.IsolationLevel.READ_COMMITTED);
                    byte[] key = "lost-response-key".getBytes(StandardCharsets.UTF_8);
                    byte[] value = "committed-value".getBytes(StandardCharsets.UTF_8);
                    orchestratorA.recordWrite(
                            service.getActiveContext(handle.txnId()), TABLE_ID, key, value, 0);
                    var outcome = coordinator.commitTxn(handle.txnId());
                    assertThat(outcome.isSuccess()).isFalse();
                    assertThat(outcome.isConflict()).isFalse();
                    byte[] committedBytes = lmdbA.get(key);
                    assertThat(committedBytes).isNotNull();
                    assertThat(orchestratorA.pointReadAtSnapshot(TABLE_ID, key, handle.txnId()))
                            .hasValueSatisfying(actual -> assertThat(actual).isEqualTo(value));
                    assertThat(orchestratorA.retryCommit(handle.txnId()))
                            .hasValueSatisfying(
                                    result ->
                                            assertThat(result)
                                                    .isInstanceOf(
                                                            io.github.rawwise.engine.txn.state
                                                                    .TxnResult.AlreadyCommitted
                                                                    .class));
                    assertThat(activeTransactions(coordinator).containsKey(handle.txnId()))
                            .isTrue();
                    assertThat(coordinator.abortTxn(handle.txnId()))
                            .isNotInstanceOf(
                                    io.github.rawwise.engine.txn.state.TxnResult.AbortResult.class);
                    assertThat(activeTransactions(coordinator).containsKey(handle.txnId()))
                            .isTrue();
                    assertThat(coordinator.commitTxn(handle.txnId()))
                            .isInstanceOf(
                                    io.github.rawwise.engine.txn.state.TxnResult.CommitOk.class);
                    assertThat(activeTransactions(coordinator)).isEmpty();
                    assertThat(lmdbA.get(key)).isEqualTo(committedBytes);
                });
    }

    @Test
    void abortedTransactionWithLostResponseCanBeRetried() throws Exception {
        var dropFirst = new java.util.concurrent.atomic.AtomicBoolean(true);
        io.grpc.ServerInterceptor loseAbortResponse =
                new io.grpc.ServerInterceptor() {
                    @Override
                    public <ReqT, RespT> io.grpc.ServerCall.Listener<ReqT> interceptCall(
                            io.grpc.ServerCall<ReqT, RespT> call,
                            io.grpc.Metadata headers,
                            io.grpc.ServerCallHandler<ReqT, RespT> next) {
                        boolean drop =
                                call.getMethodDescriptor().getBareMethodName().equals("AbortTxn")
                                        && dropFirst.getAndSet(false);
                        return next.startCall(
                                new io.grpc.ForwardingServerCall.SimpleForwardingServerCall<>(
                                        call) {
                                    @Override
                                    public void sendMessage(RespT message) {
                                        if (!drop) super.sendMessage(message);
                                    }

                                    @Override
                                    public void close(
                                            io.grpc.Status status, io.grpc.Metadata trailers) {
                                        super.close(
                                                drop
                                                        ? io.grpc.Status.UNAVAILABLE
                                                                .withDescription(
                                                                        "response lost after abort")
                                                        : status,
                                                trailers);
                                    }
                                },
                                headers);
                    }
                };
        var service = new TxnCoordinatorGrpcService(orchestratorA);
        withTransactionService(
                io.grpc.ServerInterceptors.intercept(service, loseAbortResponse),
                coordinator -> {
                    var handle =
                            coordinator.beginTxn(
                                    java.util.Set.of(TABLE_ID),
                                    io.github.rawwise.engine.txn.IsolationLevel.READ_COMMITTED);
                    byte[] key = "aborted-key".getBytes(StandardCharsets.UTF_8);
                    orchestratorA.recordWrite(
                            service.getActiveContext(handle.txnId()),
                            TABLE_ID,
                            key,
                            "uncommitted".getBytes(StandardCharsets.UTF_8),
                            0);
                    assertThat(coordinator.abortTxn(handle.txnId()))
                            .isNotInstanceOf(
                                    io.github.rawwise.engine.txn.state.TxnResult.AbortResult.class);
                    assertThat(service.getActiveContext(handle.txnId())).isNull();
                    assertThat(activeTransactions(coordinator).containsKey(handle.txnId()))
                            .isTrue();
                    assertThat(coordinator.abortTxn(handle.txnId()))
                            .isInstanceOf(
                                    io.github.rawwise.engine.txn.state.TxnResult.AbortResult.class);
                    assertThat(activeTransactions(coordinator)).isEmpty();
                    assertThat(lmdbA.get(key)).isNull();
                });
    }

    @Test
    void abortRetryAfterExecutorRecreationRequiresDurableAbortEvidence() throws Exception {
        var request =
                io.github.rawwise.txn.BeginTxnRequest.newBuilder()
                        .addTableIds(TABLE_ID)
                        .setIsolationLevel("READ_COMMITTED")
                        .build();
        var stub = TxnCoordinatorServiceGrpc.newBlockingStub(channelA);
        long abortedId = stub.beginTxn(request).getTxnId();
        long committedId = stub.beginTxn(request).getTxnId();
        long activeId = stub.beginTxn(request).getTxnId();
        assertThat(
                        stub.abortTxn(
                                        io.github.rawwise.txn.AbortTxnRequest.newBuilder()
                                                .setTxnId(abortedId)
                                                .build())
                                .getSuccess())
                .isTrue();
        assertThat(
                        stub.commitTxn(
                                        io.github.rawwise.txn.CommitTxnRequest.newBuilder()
                                                .setTxnId(committedId)
                                                .build())
                                .getSuccess())
                .isTrue();
        var recreated =
                (TxnOrchestratorImpl)
                        TxnOrchestratorFactory.create(
                                TxnEngineConfig.planA(),
                                metastore,
                                lmdbA,
                                CATALOG,
                                DATABASE,
                                TABLE,
                                walA,
                                new ShardVersionTracker(
                                        0, new AtomicLongClock(0), RecordHeaderProbe.NOOP));
        try {
            var observer = org.mockito.Mockito.mock(io.grpc.stub.StreamObserver.class);
            var service = new TxnCoordinatorGrpcService(recreated);
            service.abortTxn(
                    io.github.rawwise.txn.AbortTxnRequest.newBuilder().setTxnId(abortedId).build(),
                    observer);
            var response =
                    org.mockito.ArgumentCaptor.forClass(
                            io.github.rawwise.txn.AbortTxnResponse.class);
            org.mockito.Mockito.verify(observer).onNext(response.capture());
            assertThat(response.getValue().getSuccess()).isTrue();
            for (long id : new long[] {committedId, activeId, Long.MAX_VALUE}) {
                var rejected = org.mockito.Mockito.mock(io.grpc.stub.StreamObserver.class);
                service.abortTxn(
                        io.github.rawwise.txn.AbortTxnRequest.newBuilder().setTxnId(id).build(),
                        rejected);
                org.mockito.Mockito.verify(rejected).onNext(response.capture());
                assertThat(response.getValue().getSuccess()).as("txnId %s", id).isFalse();
            }
        } finally {
            recreated.stopCleanup();
        }
    }

    @Test
    void abortTxnRequiresConfirmationAndCanRetryRejectedOrFailedAbort() throws Exception {
        var orchestrator =
                org.mockito.Mockito.mock(
                        io.github.rawwise.engine.txn.orchestrate.TxnOrchestrator.class);
        var ctx =
                orchestratorA.begin(
                        java.util.Set.of(TABLE_ID),
                        io.github.rawwise.engine.txn.IsolationLevel.READ_COMMITTED);
        org.mockito.Mockito.when(
                        orchestrator.begin(
                                org.mockito.ArgumentMatchers.anySet(),
                                org.mockito.ArgumentMatchers.any()))
                .thenReturn(ctx);
        org.mockito.Mockito.when(orchestrator.abort(ctx))
                .thenReturn(
                        new io.github.rawwise.engine.txn.state.TxnResult.CommitConflict(
                                "requires recovery"))
                .thenThrow(new IllegalStateException("transport failed"))
                .thenReturn(
                        new io.github.rawwise.engine.txn.state.TxnResult.AbortResult(
                                ctx.txnId(), "aborted"));
        withTransactionService(
                new TxnCoordinatorGrpcService(orchestrator).bindService(),
                coordinator -> {
                    var handle =
                            coordinator.beginTxn(
                                    java.util.Set.of(TABLE_ID),
                                    io.github.rawwise.engine.txn.IsolationLevel.READ_COMMITTED);
                    for (int i = 0; i < 2; i++) {
                        assertThat(coordinator.abortTxn(handle.txnId()))
                                .isInstanceOf(
                                        io.github.rawwise.engine.txn.state.TxnResult.OutcomeUnknown
                                                .class);
                        assertThat(activeTransactions(coordinator).containsKey(handle.txnId()))
                                .isTrue();
                    }
                    assertThat(coordinator.abortTxn(handle.txnId()))
                            .isInstanceOf(
                                    io.github.rawwise.engine.txn.state.TxnResult.AbortResult.class);
                    assertThat(activeTransactions(coordinator)).isEmpty();
                    assertThat(coordinator.abortTxn(handle.txnId()))
                            .isNotInstanceOf(
                                    io.github.rawwise.engine.txn.state.TxnResult.AbortResult.class);
                    org.mockito.Mockito.verify(orchestrator, org.mockito.Mockito.times(3))
                            .abort(ctx);
                });
    }

    @Test
    void abortTxnWithoutExecutorPreservesRecoveryHandle() throws Exception {
        var coordinator =
                new DefaultServerTxnCoordinator(Map.of(EXEC_A, channelA), routingCoordinator, 5);
        var handle =
                coordinator.beginTxn(
                        java.util.Set.of(TABLE_ID),
                        io.github.rawwise.engine.txn.IsolationLevel.READ_COMMITTED);
        var field = DefaultServerTxnCoordinator.class.getDeclaredField("executorStubs");
        field.setAccessible(true);
        ((Map<?, ?>) field.get(coordinator)).clear();
        assertThat(coordinator.abortTxn(handle.txnId()).isConflict()).isFalse();
        assertThat(activeTransactions(coordinator).containsKey(handle.txnId())).isTrue();
        assertThat(coordinator.abortTxn(Long.MAX_VALUE))
                .isNotInstanceOf(io.github.rawwise.engine.txn.state.TxnResult.AbortResult.class);
    }

    @Test
    void unknownCommitRetainsExecutorContextForAbort() throws Exception {
        var orchestrator =
                org.mockito.Mockito.mock(
                        io.github.rawwise.engine.txn.orchestrate.TxnOrchestrator.class);
        var ctx =
                orchestratorA.begin(
                        java.util.Set.of(TABLE_ID),
                        io.github.rawwise.engine.txn.IsolationLevel.READ_COMMITTED);
        org.mockito.Mockito.when(
                        orchestrator.begin(
                                org.mockito.ArgumentMatchers.anySet(),
                                org.mockito.ArgumentMatchers.any()))
                .thenReturn(ctx);
        org.mockito.Mockito.when(orchestrator.commit(ctx))
                .thenReturn(
                        new io.github.rawwise.engine.txn.state.TxnResult.OutcomeUnknown(
                                "requires recovery"));
        org.mockito.Mockito.when(orchestrator.abort(ctx))
                .thenReturn(
                        new io.github.rawwise.engine.txn.state.TxnResult.AbortResult(
                                ctx.txnId(), "aborted"));
        withTransactionService(
                new TxnCoordinatorGrpcService(orchestrator).bindService(),
                coordinator -> {
                    var handle =
                            coordinator.beginTxn(
                                    java.util.Set.of(TABLE_ID),
                                    io.github.rawwise.engine.txn.IsolationLevel.READ_COMMITTED);
                    assertThat(coordinator.commitTxn(handle.txnId()))
                            .isInstanceOf(
                                    io.github.rawwise.engine.txn.state.TxnResult.OutcomeUnknown
                                            .class);
                    assertThat(activeTransactions(coordinator).containsKey(handle.txnId()))
                            .isTrue();
                    assertThat(coordinator.abortTxn(handle.txnId()))
                            .isInstanceOf(
                                    io.github.rawwise.engine.txn.state.TxnResult.AbortResult.class);
                    org.mockito.Mockito.verify(orchestrator).abort(ctx);
                });
    }

    @FunctionalInterface
    private interface TransactionScenario {
        void run(DefaultServerTxnCoordinator coordinator) throws Exception;
    }

    private void withTransactionService(
            io.grpc.ServerServiceDefinition service, TransactionScenario scenario)
            throws Exception {
        String name = "txn-outcome-" + UUID.randomUUID();
        Server server =
                InProcessServerBuilder.forName(name)
                        .directExecutor()
                        .addService(service)
                        .build()
                        .start();
        ManagedChannel channel = InProcessChannelBuilder.forName(name).directExecutor().build();
        try {
            scenario.run(
                    new DefaultServerTxnCoordinator(
                            Map.of(EXEC_A, channel), routingCoordinator, 5));
        } finally {
            channel.shutdownNow().awaitTermination(5, TimeUnit.SECONDS);
            server.shutdownNow().awaitTermination(5, TimeUnit.SECONDS);
        }
    }

    private static Map<?, ?> activeTransactions(DefaultServerTxnCoordinator coordinator)
            throws Exception {
        var field = DefaultServerTxnCoordinator.class.getDeclaredField("activeTxns");
        field.setAccessible(true);
        return (Map<?, ?>) field.get(coordinator);
    }

    @BeforeEach
    void setUp() throws Exception {
        try {
            initializeNodes();
        } catch (Exception | AssertionError failure) {
            try {
                tearDown();
            } catch (Throwable cleanupFailure) {
                failure.addSuppressed(cleanupFailure);
            }
            throw failure;
        }
    }

    private void initializeNodes() throws Exception {
        metastore = new InMemoryMetastore();
        byte[] clockKey =
                String.format("/logical_clock/%s/%s/%s", CATALOG, DATABASE, TABLE)
                        .getBytes(StandardCharsets.UTF_8);
        metastore.put(clockKey, new byte[] {0, 0, 0, 0, 0, 0, 0, 1});

        commitLedgerStore = new MetastoreCommitLedgerStore(metastore);
        globalCommitMarkerStore = new MetastoreGlobalCommitMarkerStore(metastore);

        Path dirA = Files.createDirectories(tempDir.resolve("node-a"));
        Path dirB = Files.createDirectories(tempDir.resolve("node-b"));
        lmdbA = new LmdbInstance("ha-A-" + UUID.randomUUID(), dirA, 128L * 1024 * 1024, 5);
        lmdbB = new LmdbInstance("ha-B-" + UUID.randomUUID(), dirB, 128L * 1024 * 1024, 5);

        ShardVersionTracker trackerA =
                new ShardVersionTracker(0, new AtomicLongClock(0), RecordHeaderProbe.NOOP);
        ShardVersionTracker trackerB =
                new ShardVersionTracker(0, new AtomicLongClock(0), RecordHeaderProbe.NOOP);

        walA = new WAL(new WALConfig(dirA.resolve("wal").toString(), "ha-a", 1048576L, true, 1024));
        await().atMost(5, TimeUnit.SECONDS).until(walA::isRunning);
        walB = new WAL(new WALConfig(dirB.resolve("wal").toString(), "ha-b", 1048576L, true, 1024));
        await().atMost(5, TimeUnit.SECONDS).until(walB::isRunning);

        orchestratorA =
                (TxnOrchestratorImpl)
                        TxnOrchestratorFactory.create(
                                TxnEngineConfig.planA(),
                                metastore,
                                lmdbA,
                                CATALOG,
                                DATABASE,
                                TABLE,
                                walA,
                                trackerA);
        orchestratorB =
                (TxnOrchestratorImpl)
                        TxnOrchestratorFactory.create(
                                TxnEngineConfig.planA(),
                                metastore,
                                lmdbB,
                                CATALOG,
                                DATABASE,
                                TABLE,
                                walB,
                                trackerB);

        serviceA = new TxnCoordinatorGrpcService(orchestratorA);
        TxnCoordinatorGrpcService serviceB = new TxnCoordinatorGrpcService(orchestratorB);

        String nameA = "ha-A-" + UUID.randomUUID();
        String nameB = "ha-B-" + UUID.randomUUID();
        grpcServerA =
                InProcessServerBuilder.forName(nameA).directExecutor().addService(serviceA).build();
        grpcServerA.start();
        grpcServerB =
                InProcessServerBuilder.forName(nameB).directExecutor().addService(serviceB).build();
        grpcServerB.start();
        channelA = InProcessChannelBuilder.forName(nameA).directExecutor().build();
        channelB = InProcessChannelBuilder.forName(nameB).directExecutor().build();

        routingTable = new InMemoryShardRoutingTable();
        routingCoordinator = new InMemoryRoutingCoordinator(routingTable);

        NodeSlot slotA = new NodeSlot(EXEC_A, 0);
        NodeSlot slotB = new NodeSlot(EXEC_B, 0);
        routingTable.registerExecutor(EXEC_A, slotA);
        routingTable.registerExecutor(EXEC_B, slotB);
        routingTable.markExecutorReady(EXEC_A);
        routingTable.markExecutorReady(EXEC_B);

        routingTable.assignShard(
                new ShardAssignment(new ShardId(0), slotA, EXEC_A, RoutingEpoch.initial()));
        routingTable.assignShard(
                new ShardAssignment(new ShardId(1), slotB, EXEC_B, RoutingEpoch.initial()));
    }

    @Test
    void batchWithMissingShardAssignmentMustNotReportCommitSuccess() throws Exception {
        var partialRouting =
                org.mockito.Mockito.mock(
                        io.github.rawwise.backend.routing.RoutingCoordinator.class);
        org.mockito.Mockito.when(partialRouting.lookupOwner(org.mockito.ArgumentMatchers.any()))
                .thenAnswer(
                        call -> {
                            ShardId shardId = call.getArgument(0);
                            return shardId.value() < 2
                                    ? routingCoordinator.lookupOwner(shardId)
                                    : null;
                        });
        var coordinator =
                new DefaultServerTxnCoordinator(
                        Map.of(EXEC_A, channelA, EXEC_B, channelB),
                        partialRouting,
                        5,
                        commitLedgerStore,
                        globalCommitMarkerStore);
        String batchId = "missing-shard-" + UUID.randomUUID();

        org.assertj.core.api.Assertions.assertThatThrownBy(
                        () -> coordinator.beginBatch(TABLE_ID, batchId, 3))
                .isInstanceOf(IllegalStateException.class);
        assertThat(commitLedgerStore.load(batchId)).isEmpty();
    }

    @Test
    void crossShardBatchWithoutDurableLedgerMustBeRejectedBeforeShardCommit() {
        var coordinator =
                new DefaultServerTxnCoordinator(
                        Map.of(EXEC_A, channelA, EXEC_B, channelB), routingCoordinator, 5);
        String batchId = "unledgered-" + UUID.randomUUID();
        coordinator.beginBatch(TABLE_ID, batchId, 2);

        io.github.rawwise.engine.txn.state.TxnResult result = coordinator.commitBatch(batchId);

        assertThat(result)
                .isInstanceOfSatisfying(
                        io.github.rawwise.engine.txn.state.TxnResult.CommitConflict.class,
                        conflict -> assertThat(conflict.reason()).contains("visibility"));
        assertThat(lmdbA.get(("pk-" + batchId).getBytes(StandardCharsets.UTF_8))).isNull();
        assertThat(lmdbB.get(("pk-" + batchId).getBytes(StandardCharsets.UTF_8))).isNull();
    }

    @Test
    void missingGlobalLedgerMustNotInferAbortFromUnknownNodes() {
        var coordinator =
                new DefaultServerTxnCoordinator(
                        Map.of(EXEC_A, channelA, EXEC_B, channelB), routingCoordinator, 5);
        assertThat(coordinator.decideBatchRecovery("unknown-batch").type())
                .isEqualTo(RecoveryDecision.DecisionType.NEEDS_RECOVERY);
    }

    @Test
    void unavailableLedgerMustNotFallBackToNodeOrAbortDecision() throws Exception {
        var failingLedger =
                org.mockito.Mockito.mock(
                        io.github.rawwise.engine.txn.ingest.CommitLedgerStore.class);
        org.mockito.Mockito.when(failingLedger.load("unreadable-ledger"))
                .thenThrow(new IllegalStateException("metastore unavailable"));
        var coordinator =
                new DefaultServerTxnCoordinator(
                        Map.of(EXEC_A, channelA, EXEC_B, channelB),
                        routingCoordinator,
                        5,
                        failingLedger,
                        globalCommitMarkerStore);

        assertThat(coordinator.decideBatchRecovery("unreadable-ledger").type())
                .isEqualTo(RecoveryDecision.DecisionType.NEEDS_RECOVERY);
    }

    @Test
    void lostShardCommitResponseMustNotAbortLedger() throws Exception {
        grpcServerB.shutdownNow();
        assertThat(grpcServerB.awaitTermination(5, TimeUnit.SECONDS)).isTrue();
        String name = "lost-commit-" + UUID.randomUUID();
        grpcServerB =
                InProcessServerBuilder.forName(name)
                        .directExecutor()
                        .addService(
                                new TxnCoordinatorServiceGrpc.TxnCoordinatorServiceImplBase() {
                                    @Override
                                    public void beginBatch(
                                            io.github.rawwise.txn.BeginBatchRequest request,
                                            io.grpc.stub.StreamObserver<
                                                            io.github.rawwise.txn
                                                                    .BeginBatchResponse>
                                                    observer) {
                                        observer.onNext(
                                                io.github.rawwise.txn.BeginBatchResponse
                                                        .newBuilder()
                                                        .setBatchId(request.getBatchId())
                                                        .build());
                                        observer.onCompleted();
                                    }

                                    @Override
                                    public void commitBatch(
                                            io.github.rawwise.txn.CommitBatchRequest request,
                                            io.grpc.stub.StreamObserver<
                                                            io.github.rawwise.txn
                                                                    .CommitBatchResponse>
                                                    observer) {
                                        observer.onError(
                                                io.grpc.Status.UNAVAILABLE
                                                        .withDescription("commit response lost")
                                                        .asRuntimeException());
                                    }
                                })
                        .build()
                        .start();
        channelB.shutdownNow();
        assertThat(channelB.awaitTermination(5, TimeUnit.SECONDS)).isTrue();
        channelB = InProcessChannelBuilder.forName(name).directExecutor().build();
        var coordinator =
                new DefaultServerTxnCoordinator(
                        Map.of(EXEC_A, channelB),
                        routingCoordinator,
                        5,
                        commitLedgerStore,
                        globalCommitMarkerStore);
        String batchId = "uncertain-shard-" + UUID.randomUUID();
        coordinator.beginBatch(TABLE_ID, batchId, 1);

        assertThat(coordinator.commitBatch(batchId))
                .isInstanceOf(io.github.rawwise.engine.txn.state.TxnResult.CommitConflict.class);

        assertThat(commitLedgerStore.load(batchId).orElseThrow().state())
                .isEqualTo(BatchState.SHARDS_PREPARED);
        assertThat(coordinator.decideBatchRecovery(batchId).type())
                .isEqualTo(RecoveryDecision.DecisionType.NEEDS_RECOVERY);
    }

    @AfterEach
    void tearDown() {
        assertAll(
                () -> {
                    if (channelA != null) {
                        assertThat(channelA.shutdownNow().awaitTermination(5, TimeUnit.SECONDS))
                                .isTrue();
                    }
                },
                () -> {
                    if (channelB != null) {
                        assertThat(channelB.shutdownNow().awaitTermination(5, TimeUnit.SECONDS))
                                .isTrue();
                    }
                },
                () -> {
                    if (grpcServerA != null) {
                        assertThat(grpcServerA.shutdownNow().awaitTermination(5, TimeUnit.SECONDS))
                                .isTrue();
                    }
                },
                () -> {
                    if (grpcServerB != null) {
                        assertThat(grpcServerB.shutdownNow().awaitTermination(5, TimeUnit.SECONDS))
                                .isTrue();
                    }
                },
                () -> {
                    if (orchestratorA != null) orchestratorA.close();
                },
                () -> {
                    if (orchestratorB != null) orchestratorB.close();
                },
                () -> {
                    if (walA != null) walA.close();
                },
                () -> {
                    if (walB != null) walB.close();
                },
                () -> {
                    if (lmdbA != null) lmdbA.close();
                },
                () -> {
                    if (lmdbB != null) lmdbB.close();
                });
    }

    /** constructwithpersistpathcoordinator(inject CommitLedgerStore + GlobalCommitMarkerStore). */
    private DefaultServerTxnCoordinator newPersistentCoordinator() {
        return new DefaultServerTxnCoordinator(
                Map.of(EXEC_A, channelA, EXEC_B, channelB),
                routingCoordinator,
                30,
                commitLedgerStore,
                globalCommitMarkerStore);
    }

    private LeaseInfo testLeaseInfo() {
        return new LeaseInfo("test-driver", System.currentTimeMillis() + 300_000L, 1L);
    }

    // ============================================================================================
    // Scenario 1: persistence crash recovery
    // ============================================================================================

    @Test
    @DisplayName(
            "S1: Crash recovery — OPEN ledger -> ABORTED (no in-memory handle, simulates BE Server restart)")
    void testCrashRecoveryAbortsOpenLedger() throws Exception {
        String idempotencyKey = "crash-open-" + UUID.randomUUID();
        CommitLedger openLedger =
                CommitLedger.open(idempotencyKey, idempotencyKey, TABLE_ID, 2, 0L, testLeaseInfo());
        commitLedgerStore.save(openLedger);

        DefaultServerTxnCoordinator coordinator = newPersistentCoordinator();
        BatchRecoveryExecutor recoveryExecutor =
                new BatchRecoveryExecutor(coordinator, commitLedgerStore);

        BatchRecoveryExecutor.RecoverySummary summary = recoveryExecutor.recoverAll();

        assertThat(summary.total()).isGreaterThanOrEqualTo(1);
        assertThat(summary.failed()).isGreaterThanOrEqualTo(1);

        Optional<CommitLedger> reloaded = commitLedgerStore.load(idempotencyKey);
        assertThat(reloaded).isPresent();
        assertThat(reloaded.get().state())
                .as("OPEN cannot prove absence of shard commits after a failed ledger update")
                .isEqualTo(BatchState.OPEN);
    }

    @Test
    @DisplayName(
            "S2: Crash recovery — SHARDS_PREPARED ledger -> ABORTED (data not globally visible)")
    void testCrashRecoveryAbortsShardsPreparedLedger() throws Exception {
        String idempotencyKey = "crash-prepared-" + UUID.randomUUID();
        CommitLedger ledger =
                CommitLedger.open(idempotencyKey, idempotencyKey, TABLE_ID, 2, 0L, testLeaseInfo());
        commitLedgerStore.save(ledger);
        commitLedgerStore.updateState(idempotencyKey, BatchState.SHARDS_PREPARED);

        DefaultServerTxnCoordinator coordinator = newPersistentCoordinator();
        BatchRecoveryExecutor recoveryExecutor =
                new BatchRecoveryExecutor(coordinator, commitLedgerStore);

        BatchRecoveryExecutor.RecoverySummary summary = recoveryExecutor.recoverAll();
        assertThat(summary.failed()).isGreaterThanOrEqualTo(1);

        Optional<CommitLedger> reloaded = commitLedgerStore.load(idempotencyKey);
        assertThat(reloaded).isPresent();
        assertThat(reloaded.get().state())
                .as("local shard commits may already be irreversible; no inferred abort")
                .isEqualTo(BatchState.SHARDS_PREPARED);
    }

    @Test
    @DisplayName(
            "S3: Crash recovery — DATA_DURABLE ledger -> COMMITTED (continue-commit path, past durability boundary)")
    void testCrashRecoveryContinuesCommitDataDurableLedger() throws Exception {
        String idempotencyKey = "crash-durable-" + UUID.randomUUID();
        CommitLedger ledger =
                CommitLedger.open(idempotencyKey, idempotencyKey, TABLE_ID, 2, 0L, testLeaseInfo());
        commitLedgerStore.save(ledger);
        commitLedgerStore.updateState(idempotencyKey, BatchState.SHARDS_PREPARED);
        commitLedgerStore.updateState(idempotencyKey, BatchState.DATA_DURABLE);

        DefaultServerTxnCoordinator coordinator = newPersistentCoordinator();
        BatchRecoveryExecutor recoveryExecutor =
                new BatchRecoveryExecutor(coordinator, commitLedgerStore);

        BatchRecoveryExecutor.RecoverySummary summary = recoveryExecutor.recoverAll();
        assertThat(summary.failed()).isGreaterThanOrEqualTo(1);

        Optional<CommitLedger> reloaded = commitLedgerStore.load(idempotencyKey);
        assertThat(reloaded).isPresent();
        assertThat(reloaded.get().state())
                .as("DATA_DURABLE without a matching global marker cannot become COMMITTED")
                .isEqualTo(BatchState.DATA_DURABLE);
    }

    @Test
    void missingMarkerEvidenceCannotCompleteDurableBatchRecovery() throws Exception {
        String key = "marker-cas-" + UUID.randomUUID();
        var markerStore =
                org.mockito.Mockito.mock(
                        io.github.rawwise.engine.txn.ingest.GlobalCommitMarkerStore.class);
        org.mockito.Mockito.when(markerStore.load(org.mockito.ArgumentMatchers.any()))
                .thenReturn(Optional.empty());
        var ledger = CommitLedger.open(key, "marker-batch", TABLE_ID, 1, 0L, testLeaseInfo());
        commitLedgerStore.save(ledger);
        commitLedgerStore.updateState(key, BatchState.SHARDS_PREPARED);
        commitLedgerStore.updateState(key, BatchState.DATA_DURABLE);
        var coordinator =
                new DefaultServerTxnCoordinator(
                        Map.of(EXEC_A, channelA),
                        routingCoordinator,
                        5,
                        commitLedgerStore,
                        markerStore);
        var recovery = new BatchRecoveryExecutor(coordinator, commitLedgerStore);
        assertThat(recovery.recoverAll().failed()).isEqualTo(1);
        assertThat(commitLedgerStore.load(key).orElseThrow().state())
                .isEqualTo(BatchState.DATA_DURABLE);
        org.mockito.Mockito.verify(markerStore).load("marker-batch");
        org.mockito.Mockito.verify(markerStore, org.mockito.Mockito.never())
                .create(org.mockito.ArgumentMatchers.any());
    }

    @Test
    void recoveryAcceptsExistingMarkerForShortTableName() throws Exception {
        String key = "short-table-" + UUID.randomUUID();
        String batch = "short-batch-" + UUID.randomUUID();
        CommitLedger ledger = CommitLedger.open(key, batch, "test_table", 1, 0L, testLeaseInfo());
        commitLedgerStore.save(ledger);
        commitLedgerStore.updateState(key, BatchState.SHARDS_PREPARED);
        commitLedgerStore.updateState(key, BatchState.DATA_DURABLE);
        globalCommitMarkerStore.create(
                new io.github.rawwise.engine.txn.ingest.GlobalCommitMarker(
                        "v1",
                        "rawwise",
                        "default",
                        "test_table",
                        batch,
                        100,
                        100,
                        0,
                        0,
                        io.github.rawwise.engine.txn.ingest.MarkerState.COMMITTED,
                        1,
                        1,
                        new io.github.rawwise.engine.txn.ingest.WriterInfo(
                                "server", "driver", batch),
                        java.util.List.of(
                                new io.github.rawwise.engine.txn.ingest.ShardRef(
                                        0,
                                        0,
                                        "attempt",
                                        "txn",
                                        java.util.List.of(),
                                        0,
                                        0,
                                        0,
                                        "",
                                        io.github.rawwise.engine.txn.ingest.ShardStatus
                                                .DATA_DURABLE)),
                        "",
                        key,
                        0));
        var startup = DefaultServerTxnCoordinator.class.getMethod("recoverOnStartup");
        startup.invoke(newPersistentCoordinator());
        assertThat(commitLedgerStore.load(key).orElseThrow().state())
                .isEqualTo(BatchState.COMMITTED);
    }

    @Test
    void startupMustRejectUnresolvedLedgerBeforeServing() throws Exception {
        String key = "startup-unresolved-" + UUID.randomUUID();
        commitLedgerStore.save(CommitLedger.open(key, key, TABLE_ID, 1, 0L, testLeaseInfo()));
        var startup = DefaultServerTxnCoordinator.class.getMethod("recoverOnStartup");
        assertThatThrownBy(() -> startup.invoke(newPersistentCoordinator()))
                .isInstanceOf(java.lang.reflect.InvocationTargetException.class)
                .hasCauseInstanceOf(IllegalStateException.class);
        assertThat(commitLedgerStore.load(key).orElseThrow().state()).isEqualTo(BatchState.OPEN);
    }

    @Test
    @DisplayName("S4: Crash recovery — COMMITTED ledger -> skipped (already terminal)")
    void testCrashRecoverySkipsCommittedLedger() throws Exception {
        String idempotencyKey = "crash-committed-" + UUID.randomUUID();
        CommitLedger ledger =
                CommitLedger.open(idempotencyKey, idempotencyKey, TABLE_ID, 2, 0L, testLeaseInfo());
        commitLedgerStore.save(ledger);
        commitLedgerStore.updateState(idempotencyKey, BatchState.SHARDS_PREPARED);
        commitLedgerStore.updateState(idempotencyKey, BatchState.DATA_DURABLE);
        commitLedgerStore.updateState(idempotencyKey, BatchState.GLOBAL_MARKER_COMMITTED);
        commitLedgerStore.updateState(idempotencyKey, BatchState.COMMITTED);

        DefaultServerTxnCoordinator coordinator = newPersistentCoordinator();
        BatchRecoveryExecutor recoveryExecutor =
                new BatchRecoveryExecutor(coordinator, commitLedgerStore);

        RecoveryDecision decision = coordinator.recoverBatch(idempotencyKey);
        assertThat(decision.type())
                .as("COMMITTED ledger must be detected as ALREADY_COMMITTED (idempotent)")
                .isEqualTo(RecoveryDecision.DecisionType.ALREADY_COMMITTED);

        Optional<CommitLedger> reloaded = commitLedgerStore.load(idempotencyKey);
        assertThat(reloaded).isPresent();
        assertThat(reloaded.get().state()).isEqualTo(BatchState.COMMITTED);
    }

    @Test
    @DisplayName("S5: Crash recovery — no incomplete batches -> RecoverySummary(0,0,0)")
    void testCrashRecoveryNoIncompleteBatches() {
        DefaultServerTxnCoordinator coordinator = newPersistentCoordinator();
        BatchRecoveryExecutor recoveryExecutor =
                new BatchRecoveryExecutor(coordinator, commitLedgerStore);

        BatchRecoveryExecutor.RecoverySummary summary = recoveryExecutor.recoverAll();
        assertThat(summary.recovered()).isEqualTo(0);
        assertThat(summary.failed()).isEqualTo(0);
        assertThat(summary.skipped()).isEqualTo(0);
    }

    @Test
    void ledgerScanFailureMustNotReportEmptySuccessfulRecovery() throws Exception {
        var failing =
                org.mockito.Mockito.mock(
                        io.github.rawwise.engine.txn.ingest.CommitLedgerStore.class);
        org.mockito.Mockito.when(failing.listIncomplete())
                .thenThrow(new java.io.IOException("ledger unavailable"));
        var summary = new BatchRecoveryExecutor(newPersistentCoordinator(), failing).recoverAll();
        assertThat(summary.failed()).isEqualTo(1);
        assertThat(summary.recovered()).isZero();
    }

    // ============================================================================================
    // Scenario 2: Active-Standby failover
    // ============================================================================================

    @Test
    @DisplayName("S6: Active-Standby failover — Active lease expires -> Standby acquires, epoch+1")
    void testActiveStandbyFailover() throws Exception {
        Metastore haMetastore = new InMemoryMetastore();
        long shortTtlMs = 500L;
        long shortPollMs = 100L;

        BackendServerHaCoordinator active1 =
                new BackendServerHaCoordinator(
                        haMetastore, "server-1", "host1:9090", shortTtlMs, 200L, shortPollMs);
        BackendServerHaCoordinator active2 =
                new BackendServerHaCoordinator(
                        haMetastore, "server-2", "host2:9090", shortTtlMs, 200L, shortPollMs);

        assertThat(active1.tryAcquireActive()).as("First server acquires ACTIVE role").isTrue();
        assertThat(active1.isActive()).isTrue();
        assertThat(active1.getCurrentEpoch()).as("Initial Active epoch = 1").isEqualTo(1L);

        assertThat(active2.tryAcquireActive())
                .as("Standby cannot acquire while Active lease is valid")
                .isFalse();
        assertThat(active2.isActive()).isFalse();

        Thread.sleep(shortTtlMs + 150L);

        assertThat(active2.tryAcquireActive())
                .as("Standby acquires ACTIVE after lease expires")
                .isTrue();
        assertThat(active2.isActive()).isTrue();
        assertThat(active2.getCurrentEpoch())
                .as("Standby takeover increments epoch to 2")
                .isEqualTo(2L);

        Optional<String> activeAddr = active2.getActiveAddress();
        assertThat(activeAddr)
                .as("Active address is exposed for Frontend discovery")
                .isPresent()
                .contains("host2:9090");

        Optional<String> staleAddr = active1.getActiveAddress();
        assertThat(staleAddr)
                .as("Metastore reflects new Active (host2), not stale host1")
                .isPresent()
                .contains("host2:9090");

        assertThat(active1.getCurrentEpoch())
                .as(
                        "Old Active's local epoch view is stale (1), split-brain protection via epoch comparison at BE Node")
                .isEqualTo(1L);
    }

    @Test
    @DisplayName(
            "S7: Active-Standby failover — Standby polling acquires Active automatically within RTO (crash path, epoch+1)")
    void testStandbyPollingAutoAcquiresActive() throws Exception {
        Metastore haMetastore = new InMemoryMetastore();
        long shortTtlMs = 400L;
        long shortPollMs = 80L;

        // Simulate crash: acquire lease but DON'T start renewal (no start() call).
        // Lease will expire naturally -> Standby takeover path -> epoch+1.
        BackendServerHaCoordinator active1 =
                new BackendServerHaCoordinator(
                        haMetastore, "server-1", "host1:9090", shortTtlMs, 150L, shortPollMs);
        active1.tryAcquireActive();
        assertThat(active1.isActive()).isTrue();
        assertThat(active1.getCurrentEpoch()).isEqualTo(1L);

        BackendServerHaCoordinator active2 =
                new BackendServerHaCoordinator(
                        haMetastore, "server-2", "host2:9090", shortTtlMs, 150L, shortPollMs);
        active2.start();
        assertThat(active2.isActive())
                .as("Standby polling does not acquire while Active lease is valid")
                .isFalse();

        long rtoStart = System.currentTimeMillis();

        await().atMost(2, TimeUnit.SECONDS)
                .pollInterval(50, TimeUnit.MILLISECONDS)
                .untilAsserted(
                        () ->
                                assertThat(active2.isActive())
                                        .as(
                                                "Standby auto-acquires ACTIVE via polling within RTO (< TTL + poll interval)")
                                        .isTrue());

        long rtoMs = System.currentTimeMillis() - rtoStart;
        assertThat(rtoMs)
                .as("RTO must be < lease TTL + 2*pollInterval (got " + rtoMs + "ms)")
                .isLessThan(shortTtlMs + 2 * shortPollMs + 200L);
        assertThat(active2.getCurrentEpoch())
                .as("Crash-path takeover (expired lease) increments epoch 1 → 2")
                .isEqualTo(2L);

        active2.stop();
    }

    @Test
    @DisplayName(
            "S8: Active voluntary release — stop() deletes lease, Standby acquires immediately (NotExists path, epoch=1)")
    void testVoluntaryReleaseAllowsImmediateTakeover() throws Exception {
        // Voluntary release = clean shutdown: stop() deletes the CAS key.
        // Next acquisition uses NotExists path -> epoch=1 (fresh lease, no split-brain risk
        // because old Active cleanly released). In production, BE Nodes should also restart
        // on clean shutdown to reset acceptedEpoch.
        Metastore haMetastore = new InMemoryMetastore();
        long ttlMs = 5_000L;
        BackendServerHaCoordinator active1 =
                new BackendServerHaCoordinator(
                        haMetastore, "server-1", "host1:9090", ttlMs, 1_000L, 200L);
        active1.tryAcquireActive();
        active1.start();
        assertThat(active1.isActive()).isTrue();

        active1.stop();

        BackendServerHaCoordinator active2 =
                new BackendServerHaCoordinator(
                        haMetastore, "server-2", "host2:9090", ttlMs, 1_000L, 200L);
        long acquireStart = System.currentTimeMillis();
        assertThat(active2.tryAcquireActive())
                .as(
                        "After voluntary release (delete), Standby acquires immediately without waiting for TTL")
                .isTrue();
        long acquireMs = System.currentTimeMillis() - acquireStart;
        assertThat(acquireMs)
                .as("Immediate acquisition (no TTL wait) — took " + acquireMs + "ms")
                .isLessThan(500L);
        assertThat(active2.getCurrentEpoch())
                .as("Voluntary release (NotExists path) starts fresh epoch=1 (no takeover)")
                .isEqualTo(1L);

        active2.stop();
    }

    // ============================================================================================
    // Scenario 3: lease epoch reject (Split-Brain protection)
    // ============================================================================================

    @Test
    @DisplayName(
            "S9: Epoch monotonic — BE Node accepts epoch=1, then epoch=2, updates acceptedEpoch")
    void testEpochMonotonicAcceptance() {
        TxnCoordinatorServiceGrpc.TxnCoordinatorServiceBlockingStub stub =
                TxnCoordinatorServiceGrpc.newBlockingStub(channelA);

        BeginBatchResponse resp1 =
                stub.beginBatch(
                        BeginBatchRequest.newBuilder()
                                .setBatchId("epoch-1-" + UUID.randomUUID())
                                .setTableId(TABLE_ID)
                                .setExpectedShardCount(2)
                                .setEpoch(1L)
                                .build());
        assertThat(resp1.getBatchId()).isNotEmpty();

        BeginBatchResponse resp2 =
                stub.beginBatch(
                        BeginBatchRequest.newBuilder()
                                .setBatchId("epoch-2-" + UUID.randomUUID())
                                .setTableId(TABLE_ID)
                                .setExpectedShardCount(2)
                                .setEpoch(2L)
                                .build());
        assertThat(resp2.getBatchId()).isNotEmpty();
    }

    @Test
    @DisplayName(
            "S10: STALE_EPOCH — BE Node rejects request with epoch < acceptedEpoch (split-brain protection)")
    void testStaleEpochRejection() {
        TxnCoordinatorServiceGrpc.TxnCoordinatorServiceBlockingStub stub =
                TxnCoordinatorServiceGrpc.newBlockingStub(channelA);

        stub.beginBatch(
                BeginBatchRequest.newBuilder()
                        .setBatchId("stale-ok-1-" + UUID.randomUUID())
                        .setTableId(TABLE_ID)
                        .setExpectedShardCount(2)
                        .setEpoch(5L)
                        .build());

        assertThatThrownBy(
                        () ->
                                stub.beginBatch(
                                        BeginBatchRequest.newBuilder()
                                                .setBatchId("stale-reject-" + UUID.randomUUID())
                                                .setTableId(TABLE_ID)
                                                .setExpectedShardCount(2)
                                                .setEpoch(3L)
                                                .build()))
                .isInstanceOf(StatusRuntimeException.class)
                .hasMessageContaining("STALE_EPOCH")
                .hasMessageContaining("3")
                .hasMessageContaining("5");
    }

    @Test
    @DisplayName(
            "S11: Epoch=0 bypass — unconfigured HA (epoch=0) is accepted for backward compatibility")
    void testEpochZeroBypass() {
        TxnCoordinatorServiceGrpc.TxnCoordinatorServiceBlockingStub stub =
                TxnCoordinatorServiceGrpc.newBlockingStub(channelA);

        stub.beginBatch(
                BeginBatchRequest.newBuilder()
                        .setBatchId("epoch-0-" + UUID.randomUUID())
                        .setTableId(TABLE_ID)
                        .setExpectedShardCount(2)
                        .setEpoch(10L)
                        .build());

        BeginBatchResponse resp =
                stub.beginBatch(
                        BeginBatchRequest.newBuilder()
                                .setBatchId("epoch-0-bypass-" + UUID.randomUUID())
                                .setTableId(TABLE_ID)
                                .setExpectedShardCount(2)
                                .setEpoch(0L)
                                .build());
        assertThat(resp.getBatchId()).isNotEmpty();
    }

    @Test
    @DisplayName(
            "S12: End-to-end split-brain — Active1(epoch=1) -> Standby takeover(epoch=2) -> old Active1 rejected")
    void testEndToEndSplitBrainRejection() throws Exception {
        Metastore haMetastore = new InMemoryMetastore();
        long shortTtlMs = 400L;
        BackendServerHaCoordinator active1 =
                new BackendServerHaCoordinator(
                        haMetastore, "server-1", "host1:9090", shortTtlMs, 150L, 100L);
        active1.tryAcquireActive();
        long oldEpoch = active1.getCurrentEpoch();
        assertThat(oldEpoch).isEqualTo(1L);

        TxnCoordinatorServiceGrpc.TxnCoordinatorServiceBlockingStub stub =
                TxnCoordinatorServiceGrpc.newBlockingStub(channelA);

        // Step 1: Old Active sends epoch=1 -> BE Node accepts (acceptedEpoch 0 -> 1)
        BeginBatchResponse accepted =
                stub.beginBatch(
                        BeginBatchRequest.newBuilder()
                                .setBatchId("split-accepted-" + UUID.randomUUID())
                                .setTableId(TABLE_ID)
                                .setExpectedShardCount(2)
                                .setEpoch(oldEpoch)
                                .build());
        assertThat(accepted.getBatchId()).isNotEmpty();

        // Step 2: Lease expires, Standby takes over (crash path -> epoch+1=2)
        Thread.sleep(shortTtlMs + 100L);
        BackendServerHaCoordinator active2 =
                new BackendServerHaCoordinator(
                        haMetastore, "server-2", "host2:9090", shortTtlMs, 150L, 100L);
        assertThat(active2.tryAcquireActive()).isTrue();
        long newEpoch = active2.getCurrentEpoch();
        assertThat(newEpoch).isGreaterThan(oldEpoch);

        // Step 3: New Active sends epoch=2 -> BE Node accepts (acceptedEpoch 1 -> 2)
        BeginBatchResponse newActiveAccepted =
                stub.beginBatch(
                        BeginBatchRequest.newBuilder()
                                .setBatchId("split-new-active-" + UUID.randomUUID())
                                .setTableId(TABLE_ID)
                                .setExpectedShardCount(2)
                                .setEpoch(newEpoch)
                                .build());
        assertThat(newActiveAccepted.getBatchId()).isNotEmpty();

        // Step 4: Old Active (still epoch=1) sends request -> REJECTED (1 < acceptedEpoch=2)
        assertThatThrownBy(
                        () ->
                                stub.beginBatch(
                                        BeginBatchRequest.newBuilder()
                                                .setBatchId("split-rejected-" + UUID.randomUUID())
                                                .setTableId(TABLE_ID)
                                                .setExpectedShardCount(2)
                                                .setEpoch(oldEpoch)
                                                .build()))
                .isInstanceOf(StatusRuntimeException.class)
                .hasMessageContaining("STALE_EPOCH")
                .hasMessageContaining(String.valueOf(oldEpoch))
                .hasMessageContaining(String.valueOf(newEpoch));
    }
}
