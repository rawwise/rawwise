package io.github.rawwise.engine.txn;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertAll;

import com.google.protobuf.ByteString;
import io.github.rawwise.backend.executor.service.TxnCoordinatorGrpcService;
import io.github.rawwise.backend.routing.InMemoryRoutingCoordinator;
import io.github.rawwise.backend.routing.InMemoryShardRoutingTable;
import io.github.rawwise.backend.routing.NodeSlot;
import io.github.rawwise.backend.routing.RoutingCoordinator;
import io.github.rawwise.backend.routing.RoutingEpoch;
import io.github.rawwise.backend.routing.ShardAssignment;
import io.github.rawwise.backend.routing.ShardId;
import io.github.rawwise.backend.server.txn.DefaultServerTxnCoordinator;
import io.github.rawwise.backend.server.txn.RecoveryDecision;
import io.github.rawwise.backend.wal.WAL;
import io.github.rawwise.backend.wal.WALConfig;
import io.github.rawwise.engine.storage.DynamicMmapStoreLmdbOps;
import io.github.rawwise.engine.storage.KeyRange;
import io.github.rawwise.engine.storage.LmdbInstance;
import io.github.rawwise.engine.storage.StorageTestHelper.TestTable;
import io.github.rawwise.engine.storage.codec.NullableValueCodec;
import io.github.rawwise.engine.storage.table.TableStore;
import io.github.rawwise.engine.storage.table.key.DefaultKeyCodec;
import io.github.rawwise.engine.txn.clock.AtomicLongClock;
import io.github.rawwise.engine.txn.ingest.BatchState;
import io.github.rawwise.engine.txn.ingest.CommitLedger;
import io.github.rawwise.engine.txn.ingest.GlobalCommitMarker;
import io.github.rawwise.engine.txn.ingest.LeaseInfo;
import io.github.rawwise.engine.txn.ingest.MarkerState;
import io.github.rawwise.engine.txn.ingest.MetastoreCommitLedgerStore;
import io.github.rawwise.engine.txn.ingest.MetastoreGlobalCommitMarkerStore;
import io.github.rawwise.engine.txn.ingest.ShardRef;
import io.github.rawwise.engine.txn.ingest.ShardStatus;
import io.github.rawwise.engine.txn.ingest.WriterInfo;
import io.github.rawwise.engine.txn.orchestrate.TxnOrchestratorFactory;
import io.github.rawwise.engine.txn.orchestrate.TxnOrchestratorImpl;
import io.github.rawwise.engine.txn.state.TxnResult;
import io.github.rawwise.governance.config.TxnEngineConfig;
import io.github.rawwise.metastore.GrpcMetastoreClient;
import io.github.rawwise.metastore.InMemoryMetastore;
import io.github.rawwise.model.op.KvScan;
import io.github.rawwise.model.record.DefaultBody;
import io.github.rawwise.model.record.ImmutabilitySource;
import io.github.rawwise.model.record.Record;
import io.github.rawwise.model.record.Records;
import io.github.rawwise.model.record.Schema;
import io.github.rawwise.model.record.Types;
import io.github.rawwise.txn.BatchShardIdentity;
import io.github.rawwise.txn.BatchShardRow;
import io.github.rawwise.txn.StageBatchShardRequest;
import io.github.rawwise.txn.TxnCoordinatorServiceGrpc;
import io.grpc.ManagedChannel;
import io.grpc.Server;
import io.grpc.inprocess.InProcessChannelBuilder;
import io.grpc.inprocess.InProcessServerBuilder;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

@DisplayName(
        "Cross-Shard 2PC E2E - 2 Executors (simulated Nodes) -> gRPC -> TxnCoordinatorGrpcService -> TxnOrchestrator -> LMDB")
class CrossShardTwoPhaseCommitE2ETest {

    private static final String CATALOG = "csm_catalog";
    private static final String DATABASE = "default";
    private static final String TABLE = "csm_table";
    private static final String TABLE_ID = CATALOG + "." + DATABASE + "." + TABLE;
    private static final String EXEC_A = "exec-A";
    private static final String EXEC_B = "exec-B";

    @TempDir Path tempDir;

    private InMemoryMetastore metastore;
    private LmdbInstance lmdbA;
    private LmdbInstance lmdbB;
    private WAL walA;
    private WAL walB;
    private TxnOrchestratorImpl orchestratorA;
    private TxnOrchestratorImpl orchestratorB;
    private Server grpcServerA;
    private Server grpcServerB;
    private ManagedChannel channelA;
    private ManagedChannel channelB;
    private InMemoryShardRoutingTable routingTable;
    private RoutingCoordinator routingCoordinator;
    private TableStore tableA;
    private TableStore tableB;
    private Schema stagedSchema;

    private TableStore stagedTable(LmdbInstance writable) {
        var table =
                new TableStore(
                        TABLE_ID, 1, new DefaultKeyCodec(), () -> (id, version) -> stagedSchema);
        table.addWritableInstance(writable);
        return table;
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

        Path dirA = Files.createDirectories(tempDir.resolve("node-a"));
        Path dirB = Files.createDirectories(tempDir.resolve("node-b"));
        lmdbA = new LmdbInstance("csm-A-" + UUID.randomUUID(), dirA, 128L * 1024 * 1024, 5);
        lmdbB = new LmdbInstance("csm-B-" + UUID.randomUUID(), dirB, 128L * 1024 * 1024, 5);

        ShardVersionTracker trackerA =
                new ShardVersionTracker(0, new AtomicLongClock(0), RecordHeaderProbe.NOOP);
        ShardVersionTracker trackerB =
                new ShardVersionTracker(0, new AtomicLongClock(0), RecordHeaderProbe.NOOP);

        walA =
                new WAL(
                        new WALConfig(
                                dirA.resolve("wal").toString(), "csm-a", 1048576L, true, 1024));
        await().atMost(5, TimeUnit.SECONDS).until(walA::isRunning);
        walB =
                new WAL(
                        new WALConfig(
                                dirB.resolve("wal").toString(), "csm-b", 1048576L, true, 1024));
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

        stagedSchema =
                Schema.builder()
                        .field("id", Types.string())
                        .field("value", Types.string())
                        .primaryKey("id")
                        .build();
        tableA = stagedTable(lmdbA);
        tableB = stagedTable(lmdbB);
        routingTable = new InMemoryShardRoutingTable();
        routingCoordinator = new InMemoryRoutingCoordinator(routingTable);
        TxnCoordinatorGrpcService serviceA =
                new TxnCoordinatorGrpcService(
                        orchestratorA,
                        java.util.Set.of(TABLE_ID),
                        id -> tableA,
                        routingCoordinator,
                        EXEC_A,
                        walA,
                        metastore);
        TxnCoordinatorGrpcService serviceB =
                new TxnCoordinatorGrpcService(
                        orchestratorB,
                        java.util.Set.of(TABLE_ID),
                        id -> tableB,
                        routingCoordinator,
                        EXEC_B,
                        walB,
                        metastore);

        String nameA = "csm-A-" + UUID.randomUUID();
        String nameB = "csm-B-" + UUID.randomUUID();
        grpcServerA =
                InProcessServerBuilder.forName(nameA).directExecutor().addService(serviceA).build();
        grpcServerA.start();
        grpcServerB =
                InProcessServerBuilder.forName(nameB).directExecutor().addService(serviceB).build();
        grpcServerB.start();
        channelA = InProcessChannelBuilder.forName(nameA).directExecutor().build();
        channelB = InProcessChannelBuilder.forName(nameB).directExecutor().build();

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
                    if (tableA != null) tableA.close();
                    else if (lmdbA != null) lmdbA.close();
                },
                () -> {
                    if (tableB != null) tableB.close();
                    else if (lmdbB != null) lmdbB.close();
                });
    }

    private DefaultServerTxnCoordinator newCoordinator() {
        return new DefaultServerTxnCoordinator(
                Map.of(EXEC_A, channelA, EXEC_B, channelB),
                routingCoordinator,
                30,
                new MetastoreCommitLedgerStore(metastore),
                new MetastoreGlobalCommitMarkerStore(metastore));
    }

    private DefaultServerTxnCoordinator stagedCoordinator() {
        return new DefaultServerTxnCoordinator(
                Map.of(EXEC_A, channelA, EXEC_B, channelB),
                routingCoordinator,
                30,
                new MetastoreCommitLedgerStore(metastore),
                new MetastoreGlobalCommitMarkerStore(metastore),
                metastore);
    }

    @Test
    @DisplayName("Cross-shard commit must be rejected even with a global ledger")
    void testCrossShardBeginBatchCommitBatch() {
        DefaultServerTxnCoordinator coordinator = newCoordinator();
        String batchId = "cross-commit-" + UUID.randomUUID();

        var handle = coordinator.beginBatch(TABLE_ID, batchId, 2);

        assertThat(handle).isNotNull();
        assertThat(handle.expectedShardCount()).isEqualTo(2);
        assertThat(handle.shardAssignments()).hasSize(2);
        assertThat(handle.shardAssignments()).containsKeys(0, 1);

        TxnResult result = coordinator.commitBatch(batchId);

        assertThat(result)
                .isInstanceOfSatisfying(
                        TxnResult.CommitConflict.class,
                        conflict -> assertThat(conflict.reason()).contains("visibility"));
        assertThat(orchestratorA.decideBatchRecovery(batchId)).isEqualTo("needs-abort");
        assertThat(orchestratorB.decideBatchRecovery(batchId)).isEqualTo("needs-abort");
    }

    @Test
    void secondParticipantUnavailableDoesNotExposeFirstParticipantsStagedRows() throws Exception {
        Schema schema = stagedSchema;
        byte[] baseA = tableA.getKeyCodec().encodePrimaryKey(Map.of("id", "baseline-a"));
        byte[] baseB = tableB.getKeyCodec().encodePrimaryKey(Map.of("id", "baseline-b"));
        byte[] newA = tableA.getKeyCodec().encodePrimaryKey(Map.of("id", "staged-a"));
        byte[] newB = tableB.getKeyCodec().encodePrimaryKey(Map.of("id", "staged-b"));
        byte[] baselineA = rowValue(tableA, schema, baseA, "baseline-a", "original");
        byte[] baselineB = rowValue(tableB, schema, baseB, "baseline-b", "original");
        lmdbA.put(baseA, baselineA);
        lmdbB.put(baseB, baselineB);
        assertBaselineOnly(tableA, baseA, newA, baselineA);
        assertBaselineOnly(tableB, baseB, newB, baselineB);

        String batchId = "partial-stage";
        newCoordinator().beginBatch(TABLE_ID, batchId, 2);
        var requestA =
                stageRequest(
                        batchId,
                        0,
                        newA,
                        rowValue(tableA, schema, newA, "staged-a", "first staged row"));
        var changedA =
                stageRequest(
                        batchId, 0, newA, rowValue(tableA, schema, newA, "staged-a", "changed"));
        var requestB =
                stageRequest(
                        batchId,
                        1,
                        newB,
                        rowValue(tableB, schema, newB, "staged-b", "second staged row"));
        var stubA = TxnCoordinatorServiceGrpc.newBlockingStub(channelA);
        var stage = stubA.stageBatchShard(requestA);
        assertThat(stage.getInstanceId()).isNotBlank();
        assertThat(stage.getWriteSetDigest().isEmpty()).isFalse();
        assertThat(walA.readDurableRecords())
                .anySatisfy(
                        record -> {
                            assertThat(record.marker()).isEqualTo("BATCH_SHARD_STAGE");
                            assertThat(record.value()).isEqualTo(stage.toByteArray());
                        });
        assertThat(
                        TxnCoordinatorServiceGrpc.newBlockingStub(channelA)
                                .queryBatchShardStage(requestA.getShard()))
                .isEqualTo(stage);
        assertThat(tableA.getPendingInstance(stage.getInstanceId()).get(newA))
                .isEqualTo(requestA.getRows(0).getValue().toByteArray());
        assertThat(stubA.stageBatchShard(requestA)).isEqualTo(stage);
        assertThatThrownBy(() -> stubA.stageBatchShard(changedA))
                .isInstanceOfSatisfying(
                        io.grpc.StatusRuntimeException.class,
                        e ->
                                assertThat(e.getStatus().getCode())
                                        .isEqualTo(io.grpc.Status.Code.ALREADY_EXISTS));

        var stale =
                requestA.getShard().toBuilder()
                        .setRoutingEpoch(RoutingEpoch.initial().value() + 1)
                        .build();
        assertThatThrownBy(
                        () -> stubA.stageBatchShard(requestA.toBuilder().setShard(stale).build()))
                .isInstanceOfSatisfying(
                        io.grpc.StatusRuntimeException.class,
                        e ->
                                assertThat(e.getStatus().getCode())
                                        .isEqualTo(io.grpc.Status.Code.FAILED_PRECONDITION));
        assertThatThrownBy(() -> stubA.queryBatchShardStage(stale))
                .isInstanceOfSatisfying(
                        io.grpc.StatusRuntimeException.class,
                        e ->
                                assertThat(e.getStatus().getCode())
                                        .isEqualTo(io.grpc.Status.Code.FAILED_PRECONDITION));

        var staged = tableA.getPendingInstance(stage.getInstanceId());
        staged.close();
        tableA = stagedTable(lmdbA);
        assertThat(tableA.getPendingInstance(stage.getInstanceId())).isNull();
        assertThat(stubA.queryBatchShardStage(requestA.getShard())).isEqualTo(stage);
        assertThat(tableA.getPendingInstance(stage.getInstanceId()).get(newA))
                .isEqualTo(requestA.getRows(0).getValue().toByteArray());
        assertThat(stubA.stageBatchShard(requestA)).isEqualTo(stage);

        grpcServerB.shutdownNow();
        assertThatThrownBy(
                        () ->
                                TxnCoordinatorServiceGrpc.newBlockingStub(channelB)
                                        .stageBatchShard(requestB))
                .isInstanceOfSatisfying(
                        io.grpc.StatusRuntimeException.class,
                        e ->
                                assertThat(e.getStatus().getCode())
                                        .isEqualTo(io.grpc.Status.Code.UNAVAILABLE));
        assertBaselineOnly(tableA, baseA, newA, baselineA);
        assertBaselineOnly(tableB, baseB, newB, baselineB);
    }

    @Test
    void localCoordinatorCannotPublishAfterDurableAuthorityIsClaimed() throws Exception {
        var local = stagedCoordinator();
        String batchId = "local-after-authority-claim";
        local.beginBatch(TABLE_ID, batchId, 2);
        stageBothShards(batchId);
        claimRouteAuthority(null);

        assertThat(local.commitBatch(batchId)).isInstanceOf(TxnResult.CommitConflict.class);
        assertThat(local.abortBatch(batchId)).isInstanceOf(TxnResult.CommitConflict.class);
        assertThat(new MetastoreGlobalCommitMarkerStore(metastore).loadForTable(TABLE_ID, batchId))
                .isEmpty();
    }

    @Test
    void canRetryUnchangedParticipantsAfterRouteAdvancesOnSameCoordinator() throws Exception {
        var authority = claimRouteAuthority(null);
        var coordinator = versionedCoordinatorFor(authority);
        String batchId = "revision-retry";
        var original = coordinator.beginBatch(TABLE_ID, batchId, 2);
        var stubA = TxnCoordinatorServiceGrpc.newBlockingStub(channelA);
        var stubB = TxnCoordinatorServiceGrpc.newBlockingStub(channelB);
        stubA.stageBatchShard(
                StageBatchShardRequest.newBuilder().setShard(original.stageIdentity(0)).build());
        stubB.stageBatchShard(
                StageBatchShardRequest.newBuilder().setShard(original.stageIdentity(1)).build());

        authority.registerExecutor("unused", new NodeSlot("review-node", 0));
        authority.markExecutorReady("unused");

        assertThat(coordinator.commitBatch(batchId)).isInstanceOf(TxnResult.CommitConflict.class);
        var retry = coordinator.beginBatch(TABLE_ID, batchId, 2);
        assertThat(retry.routeVersion()).isNotEqualTo(original.routeVersion());
        assertThat(retry.stageIdentity(0)).isEqualTo(original.stageIdentity(0));
        assertThat(retry.stageIdentity(1)).isEqualTo(original.stageIdentity(1));
        assertThat(coordinator.commitBatch(batchId)).isInstanceOf(TxnResult.CommitOk.class);
        assertThat(coordinator.abortBatch(batchId)).isInstanceOf(TxnResult.AlreadyCommitted.class);
    }

    @Test
    void newRouteGenerationCannotCommitOldStageReceiptsAtTheSameShardEpoch() throws Exception {
        var before = versionedCoordinator(null);
        String batchId = "generation-switch";
        var old = before.beginBatch(TABLE_ID, batchId, 2);
        byte[] keyA = tableA.getKeyCodec().encodePrimaryKey(Map.of("id", "generation-a"));
        byte[] keyB = tableB.getKeyCodec().encodePrimaryKey(Map.of("id", "generation-b"));
        var requestA =
                stageRequest(
                        batchId,
                        0,
                        keyA,
                        rowValue(tableA, stagedSchema, keyA, "generation-a", "first"));
        var requestB =
                stageRequest(
                        batchId,
                        1,
                        keyB,
                        rowValue(tableB, stagedSchema, keyB, "generation-b", "second"));
        var stubA = TxnCoordinatorServiceGrpc.newBlockingStub(channelA);
        var stubB = TxnCoordinatorServiceGrpc.newBlockingStub(channelB);
        var oldRequestA = requestA.toBuilder().setShard(old.stageIdentity(0)).build();
        var oldA = stubA.stageBatchShard(oldRequestA);
        var oldB =
                stubB.stageBatchShard(requestB.toBuilder().setShard(old.stageIdentity(1)).build());
        var oldInstanceA = tableA.getPendingInstance(oldA.getInstanceId());
        var oldInstanceB = tableB.getPendingInstance(oldB.getInstanceId());
        var oldPathA = oldInstanceA.path();
        var oldPathB = oldInstanceB.path();
        var decisions = new MetastoreGlobalCommitMarkerStore(metastore);

        var after = versionedCoordinator(old.routeVersion());
        var current = after.beginBatch(TABLE_ID, batchId, 2);
        assertThat(current.routingEpochs()).isEqualTo(old.routingEpochs());
        assertThat(current.routeVersion().generation())
                .isNotEqualTo(old.routeVersion().generation());
        assertThat(before.commitBatch(batchId)).isInstanceOf(TxnResult.CommitConflict.class);
        assertThat(after.commitBatch(batchId)).isInstanceOf(TxnResult.CommitConflict.class);
        assertThat(new MetastoreGlobalCommitMarkerStore(metastore).loadForTable(TABLE_ID, batchId))
                .isEmpty();

        var newA =
                stubA.stageBatchShard(
                        requestA.toBuilder().setShard(current.stageIdentity(0)).build());
        var newB =
                stubB.stageBatchShard(
                        requestB.toBuilder().setShard(current.stageIdentity(1)).build());
        assertThat(newA.getInstanceId()).isNotEqualTo(oldA.getInstanceId());
        DynamicMmapStoreLmdbOps.recoverBatchShards(tableA, decisions);
        DynamicMmapStoreLmdbOps.recoverBatchShards(tableB, decisions);
        assertThat(tableA.pendingInstanceIds())
                .contains(oldA.getInstanceId(), newA.getInstanceId());
        assertThat(tableB.pendingInstanceIds())
                .contains(oldB.getInstanceId(), newB.getInstanceId());
        assertThat(oldPathA).exists();
        assertThat(oldPathB).exists();

        assertThat(after.commitBatch(batchId)).isInstanceOf(TxnResult.CommitOk.class);
        assertThat(after.abortBatch(batchId)).isInstanceOf(TxnResult.AlreadyCommitted.class);
        DynamicMmapStoreLmdbOps.recoverBatchShards(tableA, decisions);
        try (var lockChannel =
                        java.nio.channels.FileChannel.open(
                                oldPathB.resolve(LmdbInstance.LOCK_EXTENSION),
                                java.nio.file.StandardOpenOption.CREATE,
                                java.nio.file.StandardOpenOption.WRITE);
                var ignored = lockChannel.lock()) {
            DynamicMmapStoreLmdbOps.recoverBatchShards(tableB, decisions);
            assertThat(oldPathB.resolve("data.mdb")).exists();
            assertThat(tableB.pendingInstanceIds()).doesNotContain(oldB.getInstanceId());
        }
        DynamicMmapStoreLmdbOps.recoverBatchShards(tableB, decisions);
        assertThat(oldPathA).doesNotExist();
        assertThat(oldPathB).doesNotExist();
        assertThat(oldInstanceA.leasePath()).doesNotExist();
        assertThat(oldInstanceB.leasePath()).doesNotExist();
        assertThat(tableA.pendingInstanceIds()).doesNotContain(oldA.getInstanceId());
        assertThat(tableB.pendingInstanceIds()).doesNotContain(oldB.getInstanceId());

        tableA.getPendingInstance(newA.getInstanceId()).close();
        tableB.getPendingInstance(newB.getInstanceId()).close();
        tableA = stagedTable(lmdbA);
        tableB = stagedTable(lmdbB);
        DynamicMmapStoreLmdbOps.recoverBatchShards(tableA, decisions);
        DynamicMmapStoreLmdbOps.recoverBatchShards(tableB, decisions);
        var view =
                TableStore.BatchReadView.capture(
                        TABLE_ID, decisions, Map.of(EXEC_A, tableA, EXEC_B, tableB));
        assertThat(tableA.getRawValue(keyA, view))
                .isEqualTo(requestA.getRows(0).getValue().toByteArray());
        assertThat(tableB.getRawValue(keyB, view))
                .isEqualTo(requestB.getRows(0).getValue().toByteArray());
        assertThatThrownBy(() -> stubA.stageBatchShard(oldRequestA))
                .isInstanceOfSatisfying(
                        io.grpc.StatusRuntimeException.class,
                        e ->
                                assertThat(e.getStatus().getCode())
                                        .isEqualTo(io.grpc.Status.Code.FAILED_PRECONDITION));
        assertThat(oldPathA).doesNotExist();
        assertThat(oldPathB).doesNotExist();
    }

    private DefaultServerTxnCoordinator versionedCoordinator(
            io.github.rawwise.backend.routing.AuthoritativeRouteVersion predecessor)
            throws IOException {
        return versionedCoordinatorFor(claimRouteAuthority(predecessor));
    }

    private InMemoryShardRoutingTable claimRouteAuthority(
            io.github.rawwise.backend.routing.AuthoritativeRouteVersion predecessor)
            throws IOException {
        var authority = InMemoryShardRoutingTable.claim(metastore, predecessor);
        for (var assignment : routingTable.assignments()) {
            authority.registerExecutor(assignment.executorId(), assignment.nodeSlot());
            authority.markExecutorReady(assignment.executorId());
            authority.assignShard(assignment);
        }
        return authority;
    }

    private DefaultServerTxnCoordinator versionedCoordinatorFor(
            InMemoryShardRoutingTable authority) {
        return new DefaultServerTxnCoordinator(
                Map.of(EXEC_A, channelA, EXEC_B, channelB),
                new InMemoryRoutingCoordinator(authority),
                30,
                new MetastoreCommitLedgerStore(metastore),
                new MetastoreGlobalCommitMarkerStore(metastore),
                metastore);
    }

    @Test
    void completeDurableShardsProduceOneDecisionThatSurvivesCoordinatorRestart() throws Exception {
        var coordinator = stagedCoordinator();
        String batchId = "complete-stage";
        coordinator.beginBatch(TABLE_ID, batchId, 2);
        byte[] keyA = tableA.getKeyCodec().encodePrimaryKey(Map.of("id", "staged-a"));
        byte[] keyB = tableB.getKeyCodec().encodePrimaryKey(Map.of("id", "staged-b"));
        var requestA =
                stageRequest(
                        batchId,
                        0,
                        keyA,
                        rowValue(tableA, stagedSchema, keyA, "staged-a", "first"));
        var requestB =
                stageRequest(
                        batchId,
                        1,
                        keyB,
                        rowValue(tableB, stagedSchema, keyB, "staged-b", "second"));
        var stagedA = TxnCoordinatorServiceGrpc.newBlockingStub(channelA).stageBatchShard(requestA);
        assertThat(coordinator.commitBatch(batchId)).isInstanceOf(TxnResult.CommitConflict.class);
        assertThat(new MetastoreGlobalCommitMarkerStore(metastore).load(batchId)).isEmpty();
        var stagedB = TxnCoordinatorServiceGrpc.newBlockingStub(channelB).stageBatchShard(requestB);
        assertThat(tableA.getRawValue(keyA)).isNull();
        assertThat(tableB.getRawValue(keyB)).isNull();

        var decisions = new MetastoreGlobalCommitMarkerStore(metastore);
        var owners = Map.of(EXEC_A, tableA, EXEC_B, tableB);
        var before = TableStore.BatchReadView.capture(TABLE_ID, decisions, owners);
        assertThat(coordinator.commitBatch(batchId)).isInstanceOf(TxnResult.CommitOk.class);
        var after = TableStore.BatchReadView.capture(TABLE_ID, decisions, owners);
        assertThat(tableA.getRawValue(keyA, before)).isNull();
        assertThat(tableB.getRawValue(keyB, before)).isNull();
        assertThat(tableA.getRawValue(keyA, after))
                .isEqualTo(requestA.getRows(0).getValue().toByteArray());
        assertThat(tableB.getRawValue(keyB, after))
                .isEqualTo(requestB.getRows(0).getValue().toByteArray());
        assertStagedScan(tableA, before, null);
        assertStagedScan(tableB, before, null);
        assertStagedScan(tableA, after, "first");
        assertStagedScan(tableB, after, "second");
        assertThatThrownBy(
                        () ->
                                TableStore.BatchReadView.capture(
                                        TABLE_ID, decisions, Map.of(EXEC_A, tableA)))
                .isInstanceOf(IllegalStateException.class);
        var marker = decisions.load(batchId).orElseThrow();
        assertThat(marker.commitTs()).isPositive();
        assertThat(marker.shards())
                .flatExtracting(ShardRef::dataRefs)
                .containsExactlyInAnyOrder(stagedA.getInstanceId(), stagedB.getInstanceId());
        var restarted = stagedCoordinator();
        restarted.recoverOnStartup();
        assertThat(restarted.queryBatchStatus(batchId))
                .isEqualTo(
                        new DefaultServerTxnCoordinator.BatchStatus(
                                "COMMITTED", marker.commitTs()));
        assertThat(restarted.commitBatch(batchId))
                .isEqualTo(new TxnResult.AlreadyCommitted(marker.commitTs()));
        assertThat(restarted.abortBatch(batchId))
                .isEqualTo(new TxnResult.AlreadyCommitted(marker.commitTs()));
    }

    @Test
    void oldRoutingEpochCannotCommitStagedShards() throws Exception {
        var coordinator = stagedCoordinator();
        String batch = "old-routing-epoch";
        coordinator.beginBatch(TABLE_ID, batch, 2);
        stageBothShards(batch);
        var shard = new ShardId(0);
        routingTable.assignShard(
                new ShardAssignment(
                        shard,
                        new NodeSlot(EXEC_A, 0),
                        EXEC_A,
                        new RoutingEpoch(RoutingEpoch.initial().value() + 1)));
        assertThat(coordinator.commitBatch(batch)).isInstanceOf(TxnResult.CommitConflict.class);
        assertThat(new MetastoreGlobalCommitMarkerStore(metastore).load(batch)).isEmpty();
    }

    @Test
    void remoteMarkerStoreCannotUseLocalRoutingFence() throws IOException {
        var remoteChannel = InProcessChannelBuilder.forName("unused-" + UUID.randomUUID()).build();
        try (var remote = new GrpcMetastoreClient(remoteChannel)) {
            var coordinator =
                    new DefaultServerTxnCoordinator(
                            Map.of(EXEC_A, channelA, EXEC_B, channelB),
                            routingCoordinator,
                            30,
                            new MetastoreCommitLedgerStore(remote),
                            new MetastoreGlobalCommitMarkerStore(remote),
                            remote);
            String batch = "remote-marker-store";
            var handle = coordinator.beginBatch(TABLE_ID, batch, 2);
            assertThat(handle.routingEpochs()).isEmpty();
            assertThat(coordinator.commitBatch(batch))
                    .isInstanceOfSatisfying(
                            TxnResult.CommitConflict.class,
                            conflict -> assertThat(conflict.reason()).contains("visibility"));
        }
    }

    @Test
    void routeChangeAfterReceiptValidationPreventsCommitMarker() throws Exception {
        var markers = new MetastoreGlobalCommitMarkerStore(metastore);
        var ledger =
                new MetastoreCommitLedgerStore(metastore) {
                    @Override
                    public Optional<io.github.rawwise.engine.txn.ingest.CommitLedger> load(
                            String key) throws IOException {
                        routingTable.assignShard(
                                new ShardAssignment(
                                        new ShardId(0),
                                        new NodeSlot(EXEC_B, 0),
                                        EXEC_B,
                                        new RoutingEpoch(RoutingEpoch.initial().value() + 1)));
                        return super.load(key);
                    }
                };
        var coordinator =
                new DefaultServerTxnCoordinator(
                        Map.of(EXEC_A, channelA, EXEC_B, channelB),
                        routingCoordinator,
                        30,
                        ledger,
                        markers,
                        metastore);
        String batch = "route-move-after-receipts";
        coordinator.beginBatch(TABLE_ID, batch, 2);
        stageBothShards(batch);
        assertThat(coordinator.commitBatch(batch))
                .isInstanceOfSatisfying(
                        TxnResult.CommitConflict.class,
                        conflict -> assertThat(conflict.reason()).contains("routing changed"));
        assertThat(markers.load(batch)).isEmpty();
    }

    @Test
    void routeCannotAdvanceBeforeInFlightAbortMarkerCas() throws Exception {
        var coordinator = stagedCoordinator();
        var decisions = new MetastoreGlobalCommitMarkerStore(metastore);
        String batch = "route-move-at-marker-cas";
        coordinator.beginBatch(TABLE_ID, batch, 2);
        stageBothShards(batch);
        var aborting = new FutureTask<>(() -> coordinator.abortBatch(batch));
        var markerAtRouteAdvance =
                new FutureTask<>(
                        () -> {
                            routingTable.assignShard(
                                    new ShardAssignment(
                                            new ShardId(0),
                                            new NodeSlot(EXEC_B, 0),
                                            EXEC_B,
                                            new RoutingEpoch(RoutingEpoch.initial().value() + 1)));
                            return decisions.load(batch);
                        });
        // Abort does not allocate a clock timestamp, so the marker CAS is its first CAS.
        synchronized (metastore) {
            var deciding = Thread.ofPlatform().daemon().start(aborting);
            await().atMost(5, TimeUnit.SECONDS)
                    .until(() -> deciding.getState() == Thread.State.BLOCKED || aborting.isDone());
            assertThat(aborting.isDone()).isFalse();
            var moving = Thread.ofPlatform().daemon().start(markerAtRouteAdvance);
            await().atMost(5, TimeUnit.SECONDS)
                    .until(
                            () ->
                                    markerAtRouteAdvance.isDone()
                                            || moving.getState() == Thread.State.WAITING);
            assertThat(markerAtRouteAdvance.isDone())
                    .as("route mutation must wait for the marker CAS")
                    .isFalse();
        }
        assertThat(aborting.get(10, TimeUnit.SECONDS)).isInstanceOf(TxnResult.AbortResult.class);
        assertThat(markerAtRouteAdvance.get(10, TimeUnit.SECONDS))
                .hasValueSatisfying(
                        marker -> assertThat(marker.state()).isEqualTo(MarkerState.ABORTED));
    }

    @Test
    void commitAndAbortRacePreservesOneDurableDecision() throws Exception {
        decisionRace(false);
    }

    @Test
    void versionedCommitAndAbortRacePreservesOneDurableDecision() throws Exception {
        decisionRace(true);
    }

    private void decisionRace(boolean versioned) throws Exception {
        DefaultServerTxnCoordinator coordinator;
        DefaultServerTxnCoordinator contender;
        if (versioned) {
            var authority = claimRouteAuthority(null);
            coordinator = versionedCoordinatorFor(authority);
            contender = versionedCoordinatorFor(authority);
        } else {
            coordinator = stagedCoordinator();
            contender = stagedCoordinator();
        }
        String batch = "commit-abort-race";
        var handle = coordinator.beginBatch(TABLE_ID, batch, 2);
        contender.beginBatch(TABLE_ID, batch, 2);
        if (versioned) {
            byte[] keyA = tableA.getKeyCodec().encodePrimaryKey(Map.of("id", "race-a"));
            byte[] keyB = tableB.getKeyCodec().encodePrimaryKey(Map.of("id", "race-b"));
            TxnCoordinatorServiceGrpc.newBlockingStub(channelA)
                    .stageBatchShard(
                            stageRequest(
                                            batch,
                                            0,
                                            keyA,
                                            rowValue(tableA, stagedSchema, keyA, "race-a", "A"))
                                    .toBuilder()
                                    .setShard(handle.stageIdentity(0))
                                    .build());
            TxnCoordinatorServiceGrpc.newBlockingStub(channelB)
                    .stageBatchShard(
                            stageRequest(
                                            batch,
                                            1,
                                            keyB,
                                            rowValue(tableB, stagedSchema, keyB, "race-b", "B"))
                                    .toBuilder()
                                    .setShard(handle.stageIdentity(1))
                                    .build());
        } else {
            stageBothShards(batch);
        }
        var start = new java.util.concurrent.CyclicBarrier(2);
        try (var pool = java.util.concurrent.Executors.newFixedThreadPool(2)) {
            var committing =
                    pool.submit(
                            () -> {
                                start.await(10, java.util.concurrent.TimeUnit.SECONDS);
                                return coordinator.commitBatch(batch);
                            });
            var aborting =
                    pool.submit(
                            () -> {
                                start.await(10, java.util.concurrent.TimeUnit.SECONDS);
                                return contender.abortBatch(batch);
                            });
            var result = committing.get(10, java.util.concurrent.TimeUnit.SECONDS);
            var abort = aborting.get(10, java.util.concurrent.TimeUnit.SECONDS);
            var marker = new MetastoreGlobalCommitMarkerStore(metastore).load(batch).orElseThrow();
            if (marker.isCommitted()) {
                assertThat(result).isEqualTo(new TxnResult.CommitOk(marker.commitTs()));
                assertThat(abort).isEqualTo(new TxnResult.AlreadyCommitted(marker.commitTs()));
            } else {
                assertThat(marker.state()).isEqualTo(MarkerState.ABORTED);
                assertThat(result).isInstanceOf(TxnResult.AbortResult.class);
                assertThat(abort).isInstanceOf(TxnResult.AbortResult.class);
            }
            assertThat(new MetastoreGlobalCommitMarkerStore(metastore).load(batch))
                    .contains(marker);
        }
    }

    private void stageBothShards(String batch) throws java.io.IOException {
        var keyA = tableA.getKeyCodec().encodePrimaryKey(Map.of("id", "a"));
        var keyB = tableB.getKeyCodec().encodePrimaryKey(Map.of("id", "b"));
        TxnCoordinatorServiceGrpc.newBlockingStub(channelA)
                .stageBatchShard(
                        stageRequest(
                                batch,
                                0,
                                keyA,
                                rowValue(tableA, stagedSchema, keyA, "a", "first")));
        TxnCoordinatorServiceGrpc.newBlockingStub(channelB)
                .stageBatchShard(
                        stageRequest(
                                batch,
                                1,
                                keyB,
                                rowValue(tableB, stagedSchema, keyB, "b", "second")));
    }

    @Test
    void restartKeepsCommittedAndUnknownShardsButReclaimsAbortedShard() throws Exception {
        var coordinator = stagedCoordinator();
        var stubA = TxnCoordinatorServiceGrpc.newBlockingStub(channelA);
        var stubB = TxnCoordinatorServiceGrpc.newBlockingStub(channelB);
        var keyA = tableA.getKeyCodec().encodePrimaryKey(Map.of("id", "a"));
        var keyB = tableB.getKeyCodec().encodePrimaryKey(Map.of("id", "b"));
        var bytesA = rowValue(tableA, stagedSchema, keyA, "a", "first");
        var bytesB = rowValue(tableB, stagedSchema, keyB, "b", "second");
        var committed = stageRequest("committed-restart", 0, keyA, bytesA);
        var aborted = stageRequest("aborted-restart", 0, keyA, bytesA);
        var unknown = stageRequest("unknown-restart", 0, keyA, bytesA);
        for (var request : List.of(committed, aborted, unknown)) {
            coordinator.beginBatch(TABLE_ID, request.getShard().getBatchId(), 2);
        }
        var commitA = stubA.stageBatchShard(committed);
        var commitB = stubB.stageBatchShard(stageRequest("committed-restart", 1, keyB, bytesB));
        var abortA = stubA.stageBatchShard(aborted);
        var unknownA = stubA.stageBatchShard(unknown);
        assertThat(coordinator.commitBatch("committed-restart"))
                .isInstanceOf(TxnResult.CommitOk.class);
        assertThat(coordinator.abortBatch("aborted-restart"))
                .isInstanceOf(TxnResult.AbortResult.class);
        var abortedFile =
                tableA.getPendingInstance(abortA.getInstanceId()).path().resolve("data.mdb");
        var unknownFile =
                tableA.getPendingInstance(unknownA.getInstanceId()).path().resolve("data.mdb");
        for (var stage : List.of(commitA, abortA, unknownA)) {
            tableA.getPendingInstance(stage.getInstanceId()).close();
        }
        tableB.getPendingInstance(commitB.getInstanceId()).close();
        tableA = stagedTable(lmdbA);
        tableB = stagedTable(lmdbB);
        var recovery =
                new io.github.rawwise.engine.storage.RecoveryManager(
                        io.github.rawwise.engine.storage.RecoveryManager.RecoveryContext.builder()
                                .storageManager(
                                        org.mockito.Mockito.mock(
                                                io.github.rawwise.engine.storage.StorageManager
                                                        .class))
                                .basePath(tempDir.toString())
                                .instanceMappedBytes(lmdbA.maxBytes())
                                .tableStoreFactory(id -> tableA)
                                .currentWritableProvider(id -> lmdbA)
                                .build());
        recovery.cleanupPendingInstances(TABLE_ID);
        assertThat(abortedFile).exists();
        recovery.setMetastore(metastore);
        recovery.cleanupPendingInstances(TABLE_ID);
        recovery.cleanupPendingInstances(TABLE_ID);
        assertThat(abortedFile).doesNotExist();
        assertThat(stagedCoordinator().abortBatch("unknown-restart"))
                .isInstanceOf(TxnResult.CommitConflict.class);
        assertThat(unknownFile).exists();
        assertThat(tableA.getPendingInstance(commitA.getInstanceId()).get(keyA)).isEqualTo(bytesA);
        assertThat(tableB.getPendingInstance(commitB.getInstanceId())).isNull();
        var view =
                TableStore.BatchReadView.capture(
                        TABLE_ID,
                        new MetastoreGlobalCommitMarkerStore(metastore),
                        Map.of(EXEC_A, tableA, EXEC_B, tableB));
        assertStagedScan(tableA, view, "first");
        assertStagedScan(tableB, view, "second");
        assertThat(stubA.queryBatchShardStage(unknown.getShard())).isEqualTo(unknownA);
        assertThatThrownBy(() -> stubA.stageBatchShard(aborted))
                .isInstanceOfSatisfying(
                        io.grpc.StatusRuntimeException.class,
                        e ->
                                assertThat(e.getStatus().getCode())
                                        .isEqualTo(io.grpc.Status.Code.FAILED_PRECONDITION));
        assertThat(abortedFile).doesNotExist();
    }

    @Test
    void recoveryPreservesStagesWithoutAnUnambiguousSameTableReplacement() throws Exception {
        var old = versionedCoordinator(null).beginBatch(TABLE_ID, "conservative-recovery", 2);
        var decisions = new MetastoreGlobalCommitMarkerStore(metastore);
        var replacement = "batch-shard-" + "a".repeat(64);
        var other = "batch-shard-" + "b".repeat(64);
        var sameShard = stagedRef(0, List.of(replacement), ShardStatus.DATA_DURABLE);
        var cases =
                Map.of(
                        "other-table", List.of(sameShard),
                        "empty-generation", List.of(sameShard),
                        "unsupported-version", List.of(sameShard),
                        "no-shards", List.<ShardRef>of(),
                        "different-shard",
                                List.of(
                                        stagedRef(
                                                1, List.of(replacement), ShardStatus.DATA_DURABLE)),
                        "legacy-ref",
                                List.of(stagedRef(0, List.of("legacy"), ShardStatus.PUBLISHED)),
                        "multi-ref",
                                List.of(
                                        stagedRef(
                                                0,
                                                List.of(replacement, other),
                                                ShardStatus.DATA_DURABLE)),
                        "duplicate-shard",
                                List.of(
                                        sameShard,
                                        stagedRef(0, List.of(other), ShardStatus.DATA_DURABLE)),
                        "duplicate-instance",
                                List.of(
                                        sameShard,
                                        stagedRef(
                                                1, List.of(replacement), ShardStatus.DATA_DURABLE)),
                        "read-failure", List.of(sameShard));
        var retained = new java.util.HashMap<String, Path>();
        for (var entry : cases.entrySet()) {
            var batch = entry.getKey();
            var identity = old.stageIdentity(0).toBuilder().setBatchId(batch);
            if (batch.equals("empty-generation")) identity.clearRoutingGeneration();
            var shard = identity.build();
            var id = DynamicMmapStoreLmdbOps.batchShardInstanceId(shard);
            var receipt =
                    io.github.rawwise.txn.BatchShardStage.newBuilder()
                            .setShard(shard)
                            .setInstanceId(id)
                            .setWriteSetDigest(ByteString.copyFrom(new byte[32]))
                            .build();
            DynamicMmapStoreLmdbOps.stageShard(
                    tableA,
                    id,
                    List.of(new byte[] {1}),
                    List.of(new byte[] {2}),
                    receipt.toByteArray(),
                    () -> {});
            retained.put(id, tableA.getPendingInstance(id).path());
            assertThat(
                            decisions.create(
                                    new GlobalCommitMarker(
                                            batch.equals("unsupported-version") ? "v2" : "v1",
                                            CATALOG,
                                            DATABASE,
                                            batch.equals("other-table") ? "other_table" : TABLE,
                                            batch,
                                            42,
                                            42,
                                            0,
                                            0,
                                            MarkerState.COMMITTED,
                                            1,
                                            2,
                                            new WriterInfo("server", "driver", batch),
                                            entry.getValue(),
                                            "",
                                            batch,
                                            0)))
                    .isTrue();
        }

        var unavailable = org.mockito.Mockito.spy(decisions);
        org.mockito.Mockito.doThrow(new IOException("Metastore unavailable"))
                .when(unavailable)
                .loadForTable(TABLE_ID, "read-failure");
        DynamicMmapStoreLmdbOps.recoverBatchShards(tableA, unavailable);
        retained.forEach(
                (id, path) -> {
                    assertThat(path.resolve("data.mdb")).exists();
                    assertThat(tableA.getPendingInstance(id)).isNotNull();
                });
    }

    private static ShardRef stagedRef(int shard, List<String> refs, ShardStatus status) {
        return new ShardRef(shard, shard, EXEC_A, "1", refs, 0, 0, 0, "a".repeat(64), status);
    }

    private static void assertStagedScan(
            TableStore table, TableStore.BatchReadView view, String value) {
        var result =
                KvScan.builder()
                        .withTable(new TestTable(TABLE_ID))
                        .withDataBlocks(table.currentDataBlocks(view))
                        .withKeyRange(KeyRange.FULL_RANGE)
                        .withReader(table.reader())
                        .build()
                        .exec();
        assertThat(result.success()).as("%s", result.message()).isTrue();
        if (value == null) assertThat(result.data()).isEmpty();
        else
            assertThat(result.data())
                    .singleElement()
                    .satisfies(row -> assertThat(row.body().value("value").raw()).isEqualTo(value));
    }

    private static byte[] rowValue(
            TableStore table, Schema schema, byte[] key, String id, String value)
            throws IOException {
        var record =
                Records.create(
                        Records.keyOf(key),
                        new DefaultBody(schema, new Object[] {id, value}),
                        1,
                        1,
                        1,
                        Record.Kind.INSERT,
                        true,
                        false,
                        ImmutabilitySource.DEFAULT);
        return NullableValueCodec.encode(table.getRecordCodec().encode(record));
    }

    private static StageBatchShardRequest stageRequest(
            String batchId, int shardId, byte[] key, byte[] value) {
        return StageBatchShardRequest.newBuilder()
                .setShard(
                        BatchShardIdentity.newBuilder()
                                .setTableId(TABLE_ID)
                                .setBatchId(batchId)
                                .setShardId(shardId)
                                .setRoutingEpoch(RoutingEpoch.initial().value()))
                .addRows(
                        BatchShardRow.newBuilder()
                                .setKey(ByteString.copyFrom(key))
                                .setValue(ByteString.copyFrom(value)))
                .build();
    }

    private static void assertBaselineOnly(
            TableStore table, byte[] baseKey, byte[] stagedKey, byte[] baseline) {
        assertThat(table.getRawValue(baseKey)).isEqualTo(baseline);
        assertThat(table.getRawValue(stagedKey)).isNull();
        var scan =
                KvScan.builder()
                        .withTable(new TestTable(TABLE_ID))
                        .withDataBlocks(table.currentDataBlocks())
                        .withKeyRange(KeyRange.FULL_RANGE)
                        .withReader(table.reader())
                        .build()
                        .exec();
        assertThat(scan.success()).as("%s", scan.message()).isTrue();
        assertThat(scan.data())
                .singleElement()
                .satisfies(
                        row -> {
                            assertThat(row.key().encoded()).isEqualTo(baseKey);
                            assertThat(row.body().value("value").raw()).isEqualTo("original");
                        });
    }

    @Test
    void directCrossShardCommitMustPreserveExistingValues() {
        byte[] key = "shared-key".getBytes(StandardCharsets.UTF_8);
        byte[] oldValue = "old-value".getBytes(StandardCharsets.UTF_8);
        byte[] newValue = "new-value".getBytes(StandardCharsets.UTF_8);
        lmdbA.put(key, oldValue);
        lmdbB.put(key, oldValue);

        for (var orchestrator : java.util.List.of(orchestratorA, orchestratorB)) {
            String batchId = "direct-cross-" + UUID.randomUUID();
            var result =
                    orchestrator.commitBatch(
                            new io.github.rawwise.engine.txn.orchestrate.TxnOrchestrator
                                    .BatchCommitRequest(
                                    TABLE_ID,
                                    batchId,
                                    batchId,
                                    0,
                                    2,
                                    java.util.List.of(key),
                                    java.util.List.of(newValue)));
            assertThat(result)
                    .isInstanceOfSatisfying(
                            TxnResult.CommitConflict.class,
                            conflict -> assertThat(conflict.reason()).contains("visibility"));
            assertThat(orchestrator.decideBatchRecovery(batchId)).isEqualTo("needs-abort");
        }
        assertThat(lmdbA.get(key)).isEqualTo(oldValue);
        assertThat(lmdbB.get(key)).isEqualTo(oldValue);
    }

    @Test
    @DisplayName("S1: cross-shard abortBatch -> AbortResult (all executors abort)")
    void testCrossShardAbortBatch() {
        DefaultServerTxnCoordinator coordinator = newCoordinator();
        String batchId = "cross-abort-" + UUID.randomUUID();

        coordinator.beginBatch(TABLE_ID, batchId, 2);

        TxnResult result = coordinator.abortBatch(batchId);

        assertThat(result).isInstanceOf(TxnResult.AbortResult.class);
    }

    @Test
    @DisplayName(
            "S3: BE Server crash (restart) -> decideBatchRecovery queries executors -> not ACTIVE_BATCH")
    void testDecideBatchRecoveryAfterCoordinatorRestart() {
        DefaultServerTxnCoordinator coordinator1 = newCoordinator();
        String batchId = "crash-recovery-" + UUID.randomUUID();

        coordinator1.beginBatch(TABLE_ID, batchId, 2);

        DefaultServerTxnCoordinator coordinator2 = newCoordinator();

        RecoveryDecision decision = coordinator2.decideBatchRecovery(batchId);

        assertThat(decision).isNotNull();
        assertThat(decision.type())
                .as("after restart batch is not in memory; must query executors")
                .isNotEqualTo(RecoveryDecision.DecisionType.ACTIVE_BATCH);
    }

    @Test
    void recoveryPreservesCommitTimestampAfterMarkerIsDurable() throws Exception {
        String batchId = "marker-durable";
        persistMarkerBeforeLedgerFinalization(batchId, 0, 1);

        var restarted = newCoordinator();
        assertThat(restarted.recoverBatch(batchId).type())
                .isEqualTo(RecoveryDecision.DecisionType.ALREADY_COMMITTED);
        assertThat(newCoordinator().queryBatchStatus(batchId))
                .isEqualTo(new DefaultServerTxnCoordinator.BatchStatus("COMMITTED", 42));
    }

    @Test
    void recoveryDoesNotCountDuplicateShardReferencesAsComplete() throws Exception {
        String batchId = "duplicate-shard-marker";
        persistMarkerBeforeLedgerFinalization(batchId, 0, 0);

        var restarted = newCoordinator();
        assertThat(restarted.recoverBatch(batchId).type())
                .isEqualTo(RecoveryDecision.DecisionType.NEEDS_RECOVERY);
        assertThat(restarted.queryBatchStatus(batchId).state()).isEqualTo("DATA_DURABLE");
    }

    private void persistMarkerBeforeLedgerFinalization(
            String batchId, int firstShard, int secondShard) throws Exception {
        // Seed only the durable crash boundary; this fixture does not stage participant rows.
        var ledgerStore = new MetastoreCommitLedgerStore(metastore);
        var markerStore = new MetastoreGlobalCommitMarkerStore(metastore);
        assertThat(
                        ledgerStore.save(
                                CommitLedger.open(
                                        batchId,
                                        batchId,
                                        TABLE_ID,
                                        2,
                                        0,
                                        new LeaseInfo("previous-coordinator", 1, 1))))
                .isTrue();
        ledgerStore.updateState(batchId, BatchState.SHARDS_PREPARED);
        ledgerStore.updateState(batchId, BatchState.DATA_DURABLE);
        assertThat(
                        markerStore.create(
                                new GlobalCommitMarker(
                                        "v1",
                                        CATALOG,
                                        DATABASE,
                                        TABLE,
                                        batchId,
                                        17,
                                        42,
                                        0,
                                        0,
                                        MarkerState.COMMITTED,
                                        1,
                                        2,
                                        new WriterInfo("server", "driver", batchId),
                                        List.of(
                                                new ShardRef(
                                                        firstShard,
                                                        0,
                                                        "attempt-a",
                                                        "txn-a",
                                                        List.of("ref-a"),
                                                        1,
                                                        1,
                                                        1,
                                                        "digest-a",
                                                        ShardStatus.DATA_DURABLE),
                                                new ShardRef(
                                                        secondShard,
                                                        1,
                                                        "attempt-b",
                                                        "txn-b",
                                                        List.of("ref-b"),
                                                        1,
                                                        2,
                                                        2,
                                                        "digest-b",
                                                        ShardStatus.DATA_DURABLE)),
                                        "manifest-digest",
                                        batchId,
                                        0)))
                .isTrue();
    }

    @Test
    @DisplayName("S4: commitBatch with unknown batchId -> CommitConflict")
    void testCommitBatchUnknownId() {
        DefaultServerTxnCoordinator coordinator = newCoordinator();

        TxnResult result = coordinator.commitBatch("nonexistent-cross-batch");

        assertThat(result).isInstanceOf(TxnResult.CommitConflict.class);
    }

    @Test
    @DisplayName("S4: abortBatch with unknown batchId -> AbortResult")
    void testAbortBatchUnknownId() {
        DefaultServerTxnCoordinator coordinator = newCoordinator();

        TxnResult result = coordinator.abortBatch("nonexistent-cross-abort");

        assertThat(result).isInstanceOf(TxnResult.AbortResult.class);
    }
}
