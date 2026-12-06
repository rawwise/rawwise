package io.github.rawwise.metastore.server;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.rawwise.backend.routing.AuthoritativeRouteVersion;
import io.github.rawwise.backend.routing.InMemoryRoutingCoordinator;
import io.github.rawwise.backend.routing.InMemoryShardRoutingTable;
import io.github.rawwise.backend.routing.NodeSlot;
import io.github.rawwise.backend.routing.RoutingEpoch;
import io.github.rawwise.backend.routing.ShardAssignment;
import io.github.rawwise.backend.routing.ShardId;
import io.github.rawwise.backend.server.txn.DefaultServerTxnCoordinator;
import io.github.rawwise.engine.txn.ingest.GlobalCommitMarker;
import io.github.rawwise.engine.txn.ingest.MarkerState;
import io.github.rawwise.engine.txn.ingest.MetastoreCommitLedgerStore;
import io.github.rawwise.engine.txn.ingest.MetastoreGlobalCommitMarkerStore;
import io.github.rawwise.engine.txn.ingest.WriterInfo;
import io.github.rawwise.engine.txn.state.TxnResult;
import io.github.rawwise.metastore.GrpcMetastoreClient;
import io.github.rawwise.metastore.Mutation;
import io.github.rawwise.metastore.Precondition;
import io.github.rawwise.metastore.RocksdbMetastore;
import io.grpc.Context;
import io.grpc.inprocess.InProcessChannelBuilder;
import io.grpc.inprocess.InProcessServerBuilder;
import java.io.IOException;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class RouteFencedMarkerTest {
    private static final String TABLE = "catalog.db.table";
    private static final String BATCH = "batch";

    @TempDir Path temp;

    @Test
    void oldMarkerCannotWriteAfterRouteVersionAdvances() throws Exception {
        markerRace(true);
    }

    @Test
    void routeAdvancePreservesMarkerThatWonFirst() throws Exception {
        markerRace(false);
    }

    @Test
    void timedOutMarkerCannotWriteAfterRouteAdvance() throws Exception {
        timedOutMarker(true);
    }

    @Test
    void queryAndRetryResolveTimedOutMarkerThatLaterWrites() throws Exception {
        timedOutMarker(false);
    }

    @Test
    void delayedTakeoverCannotReplaceTheNewAuthority() throws Exception {
        try (var remote = new RemoteCas("/routing/")) {
            var first = InMemoryShardRoutingTable.claim(remote.client, null);
            var predecessor = snapshot(first);
            remote.arm.set(true);
            var delayed =
                    new FutureTask<>(
                            () -> InMemoryShardRoutingTable.claim(remote.client, predecessor));
            Thread.ofPlatform().daemon().start(delayed);
            assertThat(remote.entered.await(5, TimeUnit.SECONDS)).isTrue();
            var winner = InMemoryShardRoutingTable.claim(remote.client, predecessor);
            remote.release.countDown();
            assertThatThrownBy(() -> delayed.get(5, TimeUnit.SECONDS))
                    .hasCauseInstanceOf(IllegalStateException.class);
            assertThat(remote.client.get(AuthoritativeRouteVersion.key()).orElseThrow())
                    .isEqualTo(snapshot(winner).bytes());
        }
    }

    @Test
    void readyAndRecoveryStatusChangesAdvanceVersionWithoutChangingShardEpoch() throws Exception {
        try (var remote = new RemoteCas("/routing/")) {
            var table = InMemoryShardRoutingTable.claim(remote.client, null);
            var routing = new InMemoryRoutingCoordinator(table);
            var slot = new NodeSlot("node", 0);
            var shard = new ShardId(0);
            var epoch = RoutingEpoch.initial();
            table.registerExecutor("exec", slot);
            table.assignShard(new ShardAssignment(shard, slot, "exec", epoch, true));
            var recovering = routing.lookupVersionedOwners(Set.of(shard));
            assertThat(table.clearRecoveringFlag(shard, epoch, null)).isTrue();
            var pending = routing.lookupVersionedOwners(Set.of(shard));
            table.markExecutorReady("exec");
            var ready = routing.lookupVersionedOwners(Set.of(shard));
            assertThat(recovering.routes().get(shard).status().name()).isEqualTo("RECOVERING");
            assertThat(pending.routes().get(shard).status().name()).isEqualTo("PENDING_READY");
            assertThat(ready.routes().get(shard).assigned()).isTrue();
            assertThat(ready.routes().get(shard).assignment().epoch()).isEqualTo(epoch);
            assertThat(pending.version().revision()).isEqualTo(recovering.version().revision() + 1);
            assertThat(ready.version().revision()).isEqualTo(pending.version().revision() + 1);
            table.assignShard(new ShardAssignment(new ShardId(1), slot, "exec", epoch));
            var beforeDown = snapshot(table);
            assertThat(table.unregisterExecutorAndCollectAssignments("exec")).hasSize(2);
            var down = routing.lookupVersionedOwners(Set.of(shard, new ShardId(1)));
            assertThat(down.routes().values())
                    .allSatisfy(
                            route -> assertThat(route.status().name()).isEqualTo("REASSIGNING"));
            assertThat(down.version().revision()).isEqualTo(beforeDown.revision() + 1);
        }
    }

    @Test
    void batchOnlyLookupCannotReturnAnArbitraryTableDecision() throws Exception {
        try (var remote = new RemoteCas("/commit_marker/")) {
            var version = snapshot(InMemoryShardRoutingTable.claim(remote.client, null));
            for (String table : List.of("first", "second")) {
                var marker =
                        new GlobalCommitMarker(
                                "v1",
                                "catalog",
                                "db",
                                table,
                                BATCH,
                                0,
                                0,
                                0,
                                0,
                                MarkerState.ABORTED,
                                1,
                                2,
                                new WriterInfo("server", "driver", BATCH),
                                List.of(),
                                "digest",
                                BATCH,
                                0);
                assertThat(remote.markers.create(marker, version.condition())).isTrue();
                assertThat(remote.markers.loadForTable("catalog.db." + table, BATCH)).isPresent();
            }
            assertThatThrownBy(() -> remote.markers.load(BATCH)).isInstanceOf(IOException.class);
        }
    }

    private void markerRace(boolean advanceFirst) throws Exception {
        try (var remote = new RemoteCas("/commit_marker/")) {
            var table = InMemoryShardRoutingTable.claim(remote.client, null);
            var version = snapshot(table);
            var marker =
                    new GlobalCommitMarker(
                            "v1",
                            "catalog",
                            "db",
                            "table",
                            BATCH,
                            0,
                            0,
                            0,
                            0,
                            MarkerState.ABORTED,
                            1,
                            2,
                            new WriterInfo("server", "driver", BATCH),
                            List.of(),
                            "digest",
                            BATCH,
                            0);
            remote.arm.set(true);
            var deciding =
                    new FutureTask<>(() -> remote.markers.create(marker, version.condition()));
            Thread.ofPlatform().daemon().start(deciding);
            assertThat(remote.entered.await(5, TimeUnit.SECONDS)).isTrue();
            if (!advanceFirst) {
                remote.release.countDown();
                assertThat(deciding.get(5, TimeUnit.SECONDS)).isTrue();
            }
            table.reassignShard(new ShardId(99));
            remote.release.countDown();
            assertThat(deciding.get(5, TimeUnit.SECONDS)).isEqualTo(!advanceFirst);
            assertThat(remote.markers.loadForTable(TABLE, BATCH).isPresent())
                    .isEqualTo(!advanceFirst);
        }
    }

    private void timedOutMarker(boolean advanceFirst) throws Exception {
        try (var remote = new RemoteCas("/commit_marker/");
                var context = Context.current().withCancellation()) {
            var table = InMemoryShardRoutingTable.claim(remote.client, null);
            table.registerExecutor("exec", new NodeSlot("node", 0));
            table.markExecutorReady("exec");
            var routing = new InMemoryRoutingCoordinator(table);
            var executor = InProcessChannelBuilder.forName("unused-participant").build();
            try {
                var coordinator =
                        new DefaultServerTxnCoordinator(
                                Map.of("exec", executor),
                                routing,
                                5,
                                new MetastoreCommitLedgerStore(remote.client),
                                remote.markers,
                                remote.client);
                var handle = coordinator.beginBatch(TABLE, BATCH, 2);
                remote.arm.set(true);
                var deciding = new FutureTask<>(context.wrap(() -> coordinator.abortBatch(BATCH)));
                Thread.ofPlatform().daemon().start(deciding);
                assertThat(remote.entered.await(5, TimeUnit.SECONDS)).isTrue();
                context.cancel(new TimeoutException("simulated expired deadline"));
                assertThat(deciding.get(5, TimeUnit.SECONDS))
                        .isInstanceOf(TxnResult.OutcomeUnknown.class);
                assertThat(coordinator.queryBatchStatus(BATCH)).isNull();
                assertThat(coordinator.beginBatch(TABLE, BATCH, 2)).isSameAs(handle);
                if (advanceFirst) table.reassignShard(new ShardId(99));
                remote.release.countDown();
                assertThat(remote.applied.get(5, TimeUnit.SECONDS)).isEqualTo(!advanceFirst);
                if (advanceFirst) {
                    assertThat(remote.markers.loadForTable(TABLE, BATCH)).isEmpty();
                    assertThat(coordinator.abortBatch(BATCH))
                            .isInstanceOf(TxnResult.OutcomeUnknown.class);
                    assertThat(coordinator.commitBatch(BATCH))
                            .isInstanceOf(TxnResult.OutcomeUnknown.class);
                } else {
                    assertThat(coordinator.queryBatchStatus(BATCH).state()).isEqualTo("ABORTED");
                    assertThat(coordinator.decideBatchRecovery(BATCH).type().name())
                            .isEqualTo("ALREADY_ABORTED");
                    assertThat(coordinator.commitBatch(BATCH))
                            .isInstanceOf(TxnResult.AbortResult.class);
                }
            } finally {
                executor.shutdownNow();
            }
        }
    }

    private static AuthoritativeRouteVersion snapshot(InMemoryShardRoutingTable table) {
        return new InMemoryRoutingCoordinator(table).lookupVersionedOwners(Set.of()).version();
    }

    private final class RemoteCas implements AutoCloseable {
        final CountDownLatch entered = new CountDownLatch(1);
        final CountDownLatch release = new CountDownLatch(1);
        final CompletableFuture<Boolean> applied = new CompletableFuture<>();
        final AtomicBoolean arm = new AtomicBoolean();
        final RocksdbMetastore rocks;
        final io.grpc.Server server;
        final GrpcMetastoreClient client;
        final MetastoreGlobalCommitMarkerStore markers;

        RemoteCas(String keyPrefix) throws Exception {
            rocks =
                    new RocksdbMetastore(temp.resolve("rocks").toString()) {
                        @Override
                        public boolean compareAndSwap(
                                List<Precondition> conditions, List<Mutation> mutations)
                                throws IOException {
                            if (mutations.size() != 1
                                    || !(mutations.getFirst() instanceof Mutation.Put put)
                                    || !new String(put.key(), UTF_8).startsWith(keyPrefix)
                                    || !arm.compareAndSet(true, false)) {
                                return super.compareAndSwap(conditions, mutations);
                            }
                            entered.countDown();
                            try {
                                if (!release.await(10, TimeUnit.SECONDS))
                                    throw new IOException("CAS not released");
                            } catch (InterruptedException e) {
                                Thread.currentThread().interrupt();
                                throw new IOException(e);
                            }
                            boolean success = super.compareAndSwap(conditions, mutations);
                            applied.complete(success);
                            return success;
                        }
                    };
            String name = InProcessServerBuilder.generateName();
            server =
                    InProcessServerBuilder.forName(name)
                            .addService(new GrpcServer.MetastoreGrpcServiceImpl(null, rocks))
                            .build()
                            .start();
            client = new GrpcMetastoreClient(InProcessChannelBuilder.forName(name).build());
            markers = new MetastoreGlobalCommitMarkerStore(client);
        }

        @Override
        public void close() throws Exception {
            release.countDown();
            try (rocks;
                    client) {
                assertThat(server.shutdownNow().awaitTermination(10, TimeUnit.SECONDS)).isTrue();
            }
        }
    }
}
