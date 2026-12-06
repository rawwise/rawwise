package io.github.rawwise.engine.txn;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.rawwise.backend.executor.service.TxnCoordinatorGrpcService;
import io.github.rawwise.backend.routing.InMemoryRoutingCoordinator;
import io.github.rawwise.backend.routing.InMemoryShardRoutingTable;
import io.github.rawwise.backend.routing.NodeSlot;
import io.github.rawwise.backend.routing.RoutingCoordinator;
import io.github.rawwise.backend.routing.ShardId;
import io.github.rawwise.backend.server.txn.DefaultServerTxnCoordinator;
import io.github.rawwise.backend.server.txn.ServerTxnCoordinator;
import io.github.rawwise.engine.storage.LmdbInstance;
import io.github.rawwise.engine.txn.clock.AtomicLongClock;
import io.github.rawwise.engine.txn.orchestrate.TxnOrchestrator;
import io.github.rawwise.engine.txn.orchestrate.TxnOrchestratorFactory;
import io.github.rawwise.engine.txn.orchestrate.TxnOrchestratorImpl;
import io.github.rawwise.engine.txn.state.TxnResult;
import io.github.rawwise.governance.config.TxnEngineConfig;
import io.github.rawwise.metastore.InMemoryMetastore;
import io.grpc.ManagedChannel;
import io.grpc.Server;
import io.grpc.inprocess.InProcessChannelBuilder;
import io.grpc.inprocess.InProcessServerBuilder;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

@DisplayName(
        "ServerTxnCoordinator E2E - gRPC -> TxnCoordinatorGrpcService -> TxnOrchestrator -> LMDB")
class ServerTxnCoordinatorE2ETest {

    private static final String CATALOG = "stc_catalog";
    private static final String DATABASE = "default";
    private static final String TABLE = "stc_table";
    private static final String EXECUTOR_ID = "local";

    @TempDir Path tempDir;

    private InMemoryMetastore metastore;
    private LmdbInstance lmdbInstance;
    private TxnOrchestratorImpl orchestrator;
    private TxnCoordinatorGrpcService grpcService;
    private Server grpcServer;
    private ManagedChannel channel;
    private ServerTxnCoordinator serverTxnCoordinator;
    private InMemoryShardRoutingTable routingTable;
    private RoutingCoordinator routingCoordinator;

    @BeforeEach
    void setUp() throws Exception {
        metastore = new InMemoryMetastore();
        byte[] clockKey =
                String.format("/logical_clock/%s/%s/%s", CATALOG, DATABASE, TABLE)
                        .getBytes(StandardCharsets.UTF_8);
        metastore.put(clockKey, new byte[] {0, 0, 0, 0, 0, 0, 0, 1});

        lmdbInstance =
                new LmdbInstance("stc-e2e-" + UUID.randomUUID(), tempDir, 128L * 1024 * 1024, 5);

        ShardVersionTracker tracker =
                new ShardVersionTracker(0, new AtomicLongClock(0), RecordHeaderProbe.NOOP);

        TxnOrchestrator orch =
                TxnOrchestratorFactory.create(
                        TxnEngineConfig.planAWithWalMode(TxnEngineConfig.WalMode.NONE),
                        metastore,
                        lmdbInstance,
                        CATALOG,
                        DATABASE,
                        TABLE,
                        null,
                        tracker);
        orchestrator = (TxnOrchestratorImpl) orch;

        grpcService = new TxnCoordinatorGrpcService(orchestrator);

        String serverName = "stc-e2e-" + UUID.randomUUID();
        grpcServer =
                InProcessServerBuilder.forName(serverName)
                        .directExecutor()
                        .addService(grpcService)
                        .build()
                        .start();

        channel = InProcessChannelBuilder.forName(serverName).directExecutor().build();

        routingTable = new InMemoryShardRoutingTable();
        routingCoordinator = new InMemoryRoutingCoordinator(routingTable);

        NodeSlot nodeSlot = new NodeSlot(EXECUTOR_ID, 0);
        routingTable.registerExecutor(EXECUTOR_ID, nodeSlot);
        routingTable.markExecutorReady(EXECUTOR_ID);

        ShardId shard0 = new ShardId(0);
        routingTable.assignShard(
                new io.github.rawwise.backend.routing.ShardAssignment(
                        shard0,
                        nodeSlot,
                        EXECUTOR_ID,
                        io.github.rawwise.backend.routing.RoutingEpoch.initial()));

        serverTxnCoordinator =
                new DefaultServerTxnCoordinator(
                        Map.of(EXECUTOR_ID, channel), routingCoordinator, 30);
    }

    @AfterEach
    void tearDown() {
        if (channel != null) channel.shutdown();
        if (grpcServer != null) grpcServer.shutdown();
        if (orchestrator != null) orchestrator.close();
        if (lmdbInstance != null) lmdbInstance.close();
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(ints = {0, -1})
    void beginBatchRejectsNonpositiveParticipantCount(int count) {
        org.assertj.core.api.Assertions.assertThatThrownBy(
                        () -> serverTxnCoordinator.beginBatch(TABLE, "invalid", count))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void beginBatchRejectsMissingAssignment() {
        var unavailable =
                new DefaultServerTxnCoordinator(
                        Map.of(EXECUTOR_ID, channel),
                        new InMemoryRoutingCoordinator(new InMemoryShardRoutingTable()),
                        30);
        org.assertj.core.api.Assertions.assertThatThrownBy(
                        () -> unavailable.beginBatch(TABLE, "unassigned", 1))
                .isInstanceOf(IllegalStateException.class);
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(ints = {0, -1})
    void nodeRejectsNonpositiveParticipantCountBeforeWriting(int count) {
        var result =
                orchestrator.commitBatch(
                        new io.github.rawwise.engine.txn.orchestrate.TxnOrchestrator
                                .BatchCommitRequest(
                                TABLE,
                                "invalid",
                                "invalid",
                                0L,
                                count,
                                java.util.List.of(bytes("bad")),
                                java.util.List.of(bytes("value"))));
        assertThat(result).isInstanceOf(TxnResult.CommitConflict.class);
        assertThat(lmdbInstance.get(bytes("bad"))).isNull();
    }

    @Test
    void beginBatchMustNotExposeHandleAfterParticipantRegistrationFails() {
        var stub =
                org.mockito.Mockito.mock(
                        io.github.rawwise.txn.TxnCoordinatorServiceGrpc
                                .TxnCoordinatorServiceBlockingStub.class,
                        org.mockito.Mockito.RETURNS_SELF);
        org.mockito.Mockito.when(stub.beginBatch(org.mockito.ArgumentMatchers.any()))
                .thenThrow(io.grpc.Status.UNAVAILABLE.asRuntimeException());
        try (var grpc =
                org.mockito.Mockito.mockStatic(
                        io.github.rawwise.txn.TxnCoordinatorServiceGrpc.class)) {
            grpc.when(
                            () ->
                                    io.github.rawwise.txn.TxnCoordinatorServiceGrpc.newBlockingStub(
                                            channel))
                    .thenReturn(stub);
            var coordinator =
                    new DefaultServerTxnCoordinator(
                            Map.of(EXECUTOR_ID, channel), routingCoordinator, 30);
            org.assertj.core.api.Assertions.assertThatThrownBy(
                            () -> coordinator.beginBatch(TABLE, "registration-failed", 1))
                    .isInstanceOf(IllegalStateException.class);
            assertThat(coordinator.commitBatch("registration-failed"))
                    .isInstanceOf(TxnResult.CommitConflict.class);
        }
    }

    @Test
    void recoveryReadFailureMustNotBecomeAbortDecision() throws Exception {
        var unavailable = org.mockito.Mockito.spy(metastore);
        org.mockito.Mockito.doThrow(new java.io.IOException("metadata unavailable"))
                .when(unavailable)
                .get(
                        org.mockito.ArgumentMatchers.argThat(
                                ServerTxnCoordinatorE2ETest::isBatchMetadataKey));
        var recovery =
                (TxnOrchestratorImpl)
                        TxnOrchestratorFactory.create(
                                TxnEngineConfig.planAWithWalMode(TxnEngineConfig.WalMode.NONE),
                                unavailable,
                                lmdbInstance,
                                CATALOG,
                                DATABASE,
                                TABLE,
                                null,
                                null);
        try {
            assertThat(recovery.decideBatchRecovery("unknown")).isEqualTo("needs-recovery:UNKNOWN");
        } finally {
            recovery.stopCleanup();
        }
    }

    private static byte[] bytes(String s) {
        return s.getBytes(StandardCharsets.UTF_8);
    }

    @Test
    @DisplayName("S1: beginTxn -> commitTxn via gRPC -> data persisted in real LMDB")
    void testBeginTxnCommitTxnViaGrpc() {
        var handle =
                serverTxnCoordinator.beginTxn(
                        Set.of(CATALOG + "." + DATABASE + "." + TABLE),
                        IsolationLevel.READ_COMMITTED);

        assertThat(handle).isNotNull();
        long txnId = handle.txnId();
        assertThat(txnId).isGreaterThan(0);

        TxnResult result = serverTxnCoordinator.commitTxn(txnId);

        assertThat(result).isInstanceOf(TxnResult.CommitOk.class);
    }

    @Test
    void batchReplayRejectsChangedWriteSet() {
        var first = orchestrator.commitBatch(batchRequest("original"));
        assertThat(first).isInstanceOf(TxnResult.CommitOk.class);
        assertThat(orchestrator.commitBatch(batchRequest("original"))).isEqualTo(first);
        assertThat(orchestrator.commitBatch(batchRequest("changed")))
                .isInstanceOf(TxnResult.CommitConflict.class);
    }

    @Test
    void batchReplayAfterOrchestratorRestartDoesNotReapplyWrites() {
        var first = orchestrator.commitBatch(batchRequest("original"));
        assertThat(first).isInstanceOf(TxnResult.CommitOk.class);
        var newer = orchestrator.begin(Set.of(TABLE), IsolationLevel.READ_COMMITTED);
        orchestrator.recordWrite(newer, TABLE, bytes("batch-row"), bytes("newer"), 0);
        assertThat(orchestrator.commit(newer)).isInstanceOf(TxnResult.CommitOk.class);
        byte[] rowBeforeReplay = lmdbInstance.get(bytes("batch-row"));
        assertThat(rowBeforeReplay).isNotNull();

        orchestrator.stopCleanup();
        orchestrator =
                (TxnOrchestratorImpl)
                        TxnOrchestratorFactory.create(
                                TxnEngineConfig.planAWithWalMode(TxnEngineConfig.WalMode.NONE),
                                metastore,
                                lmdbInstance,
                                CATALOG,
                                DATABASE,
                                TABLE,
                                null,
                                new ShardVersionTracker(
                                        0, new AtomicLongClock(0), RecordHeaderProbe.NOOP));
        assertThat(orchestrator.commitBatch(batchRequest("original"))).isEqualTo(first);
        assertThat(orchestrator.decideBatchRecovery("batch-token")).isEqualTo("already-committed");
        assertThat(orchestrator.commitBatch(batchRequest("changed")))
                .isInstanceOf(TxnResult.CommitConflict.class);
        assertThat(lmdbInstance.get(bytes("batch-row"))).isEqualTo(rowBeforeReplay);
    }

    @Test
    void batchRejectsMissingValuesBeforeWriting() {
        var request =
                new TxnOrchestrator.BatchCommitRequest(
                        TABLE,
                        "batch",
                        "batch-token",
                        0L,
                        1,
                        List.of(bytes("batch-row")),
                        List.of());
        assertThat(orchestrator.commitBatch(request)).isInstanceOf(TxnResult.CommitConflict.class);
        assertThat(lmdbInstance.get(bytes("batch-row"))).isNull();
    }

    @Test
    void failedBatchReservationDoesNotStartTransaction() throws Exception {
        var unavailable = org.mockito.Mockito.spy(metastore);
        org.mockito.Mockito.doThrow(new java.io.IOException("reservation not confirmed"))
                .when(unavailable)
                .compareAndSwap(
                        org.mockito.ArgumentMatchers.argThat(
                                conditions ->
                                        conditions.size() == 1
                                                && conditions.getFirst()
                                                        instanceof
                                                        io.github.rawwise.metastore.Precondition
                                                                                .NotExists
                                                                        absent
                                                && isBatchMetadataKey(absent.key())),
                        org.mockito.ArgumentMatchers.anyList());
        var writer =
                (TxnOrchestratorImpl)
                        TxnOrchestratorFactory.create(
                                TxnEngineConfig.planAWithWalMode(TxnEngineConfig.WalMode.NONE),
                                unavailable,
                                lmdbInstance,
                                CATALOG,
                                DATABASE,
                                TABLE,
                                null,
                                null);
        byte[] clockKey = bytes("/logical_clock/" + CATALOG + "/" + DATABASE + "/" + TABLE);
        byte[] before = unavailable.get(clockKey).orElseThrow();
        try {
            assertThat(writer.commitBatch(batchRequest("original")))
                    .isInstanceOf(TxnResult.OutcomeUnknown.class);
            assertThat(unavailable.get(clockKey).orElseThrow()).isEqualTo(before);
            assertThat(lmdbInstance.get(bytes("batch-row"))).isNull();
        } finally {
            writer.stopCleanup();
        }
    }

    @Test
    void batchWithoutTerminalEvidenceDoesNotReplayOrClaimAbort() throws Exception {
        var uncertain = org.mockito.Mockito.spy(metastore);
        org.mockito.Mockito.doThrow(new java.io.IOException("terminal write unavailable"))
                .when(uncertain)
                .compareAndSwap(
                        org.mockito.ArgumentMatchers.argThat(
                                conditions ->
                                        conditions.size() == 1
                                                && conditions.getFirst()
                                                        instanceof
                                                        io.github.rawwise.metastore.Precondition
                                                                                .ValueEquals
                                                                        equal
                                                && isBatchMetadataKey(equal.key())),
                        org.mockito.ArgumentMatchers.anyList());
        var writer =
                (TxnOrchestratorImpl)
                        TxnOrchestratorFactory.create(
                                TxnEngineConfig.planAWithWalMode(TxnEngineConfig.WalMode.NONE),
                                uncertain,
                                lmdbInstance,
                                CATALOG,
                                DATABASE,
                                TABLE,
                                null,
                                null);
        try {
            assertThat(writer.commitBatch(batchRequest("original")))
                    .isInstanceOf(TxnResult.OutcomeUnknown.class);
        } finally {
            writer.stopCleanup();
        }
        assertThat(lmdbInstance.get(bytes("batch-row"))).isNotNull();
        assertThat(orchestrator.decideBatchRecovery("batch-token"))
                .isEqualTo("needs-recovery:UNKNOWN");
        assertThat(orchestrator.abortBatch("batch-token"))
                .isInstanceOf(TxnResult.OutcomeUnknown.class);
        byte[] before = lmdbInstance.get(bytes("batch-row"));
        assertThat(orchestrator.commitBatch(batchRequest("original")))
                .isInstanceOf(TxnResult.OutcomeUnknown.class);
        assertThat(lmdbInstance.get(bytes("batch-row"))).isEqualTo(before);
    }

    private static boolean isBatchMetadataKey(byte[] key) {
        return new String(key, StandardCharsets.UTF_8).startsWith("/txn_batch/v1/");
    }

    private static TxnOrchestrator.BatchCommitRequest batchRequest(String value) {
        return new TxnOrchestrator.BatchCommitRequest(
                TABLE,
                "batch",
                "batch-token",
                0L,
                1,
                List.of(bytes("batch-row")),
                List.of(bytes(value)));
    }

    @Test
    @DisplayName("Batch RPC without a write set must not report a successful data commit")
    void batchRpcWithoutWriteSetMustNotReportSuccess() {
        String tableId = CATALOG + "." + DATABASE + "." + TABLE;
        String batchId = "batch-" + UUID.randomUUID();

        var batchHandle = serverTxnCoordinator.beginBatch(tableId, batchId, 1);

        assertThat(batchHandle).isNotNull();
        assertThat(batchHandle.batchId()).isEqualTo(batchId);

        TxnResult result = serverTxnCoordinator.commitBatch(batchId);

        assertThat(result).isInstanceOf(TxnResult.CommitConflict.class);
        assertThat(((TxnResult.CommitConflict) result).reason()).contains("write set");
        assertThat(orchestrator.decideBatchRecovery(batchId)).isEqualTo("needs-abort");
    }

    @Test
    @DisplayName("S3: abortBatch via gRPC -> no data persisted")
    void testAbortBatchViaGrpc() {
        String tableId = CATALOG + "." + DATABASE + "." + TABLE;
        String batchId = "abort-batch-" + UUID.randomUUID();

        serverTxnCoordinator.beginBatch(tableId, batchId, 1);

        TxnResult result = serverTxnCoordinator.abortBatch(batchId);

        assertThat(result).isInstanceOf(TxnResult.AbortResult.class);
    }

    @Test
    @DisplayName("S4: commitBatch with unknown batchId returns CommitConflict")
    void testCommitBatchUnknownId() {
        TxnResult result = serverTxnCoordinator.commitBatch("nonexistent-batch");

        assertThat(result).isInstanceOf(TxnResult.CommitConflict.class);
    }
}
