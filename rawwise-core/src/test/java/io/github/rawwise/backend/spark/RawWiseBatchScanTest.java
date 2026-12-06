package io.github.rawwise.backend.spark;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.google.protobuf.ByteString;
import io.github.rawwise.engine.storage.DynamicMmapStoreLmdbOps;
import io.github.rawwise.engine.storage.LmdbInstance;
import io.github.rawwise.engine.storage.codec.NullableValueCodec;
import io.github.rawwise.engine.storage.table.TableStore;
import io.github.rawwise.engine.storage.table.key.DefaultKeyCodec;
import io.github.rawwise.engine.txn.ingest.GlobalCommitMarker;
import io.github.rawwise.engine.txn.ingest.MarkerState;
import io.github.rawwise.engine.txn.ingest.MetastoreGlobalCommitMarkerStore;
import io.github.rawwise.engine.txn.ingest.ShardRef;
import io.github.rawwise.engine.txn.ingest.ShardStatus;
import io.github.rawwise.engine.txn.ingest.WriterInfo;
import io.github.rawwise.metastore.InMemoryMetastore;
import io.github.rawwise.model.record.DefaultBody;
import io.github.rawwise.model.record.ImmutabilitySource;
import io.github.rawwise.model.record.Record;
import io.github.rawwise.model.record.Records;
import io.github.rawwise.model.record.Schema;
import io.github.rawwise.model.record.SparkSchemaConverter;
import io.github.rawwise.model.record.TableMeta;
import io.github.rawwise.model.record.Types;
import io.github.rawwise.txn.BatchShardIdentity;
import io.github.rawwise.txn.BatchShardStage;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.apache.spark.sql.connector.read.InputPartition;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class RawWiseBatchScanTest {
    private static final String TABLE_ID = "rawwise.default.batch_scan";
    private static final String BATCH_ID = "spark-test";
    private static final Schema SCHEMA =
            Schema.builder().field("key", Types.string()).primaryKey("key").build();
    private static final TableMeta META =
            TableMeta.builder()
                    .withCatalogName("rawwise")
                    .withDatabaseName("default")
                    .withTableName("batch_scan")
                    .withTableType(TableMeta.TableType.PRIMARY_KEY)
                    .withSchema(SCHEMA)
                    .build();

    @TempDir Path tempDir;
    private final List<TableStore> tables = new ArrayList<>();
    private final MetastoreGlobalCommitMarkerStore decisions =
            new MetastoreGlobalCommitMarkerStore(new InMemoryMetastore());

    @AfterEach
    void closeTables() {
        tables.forEach(TableStore::close);
    }

    @Test
    void localSingleShardBatchWritesRowsWithDefaultLocalWriteFlag() throws Exception {
        io.github.rawwise.engine.storage.spi.StorageRegistry.registerDefaults();
        io.github.rawwise.engine.storage.writer.WriterFactoryBootstrap.registerAll();
        String warehouse = tempDir.resolve("spark-write").toString();
        String storeId = "local-batch-regression";
        var spark =
                org.apache.spark.sql.SparkSession.builder()
                        .master("local[1]")
                        .appName("local-batch-regression")
                        .config("spark.ui.enabled", "false")
                        .config("spark.driver.host", "127.0.0.1")
                        .config("spark.driver.bindAddress", "127.0.0.1")
                        .config("spark.sql.warehouse.dir", warehouse)
                        .getOrCreate();
        try {
            var store =
                    io.github.rawwise.engine.storage.DynamicMmapStore.getInstance(
                            warehouse, storeId);
            try {
                var write =
                        new RawWiseDataSource.RawWiseBatchWrite(
                                warehouse,
                                storeId,
                                TABLE_ID,
                                SparkSchemaConverter.toSparkSchema(SCHEMA),
                                META,
                                io.github.rawwise.governance.config.TxnEngineConfig.legacy(),
                                null);
                var factory = write.createBatchWriterFactory(() -> 1);
                try (var writer = factory.createWriter(0, 1L)) {
                    writer.write(
                            new org.apache.spark.sql.catalyst.expressions.GenericInternalRow(
                                    new Object[] {
                                        org.apache.spark.unsafe.types.UTF8String.fromString(
                                                "stored")
                                    }));
                    write.commit(
                            new org.apache.spark.sql.connector.write.WriterCommitMessage[] {
                                writer.commit()
                            });
                }
                var table = store.tableStore(TABLE_ID);
                byte[] key = table.getKeyCodec().encodePrimaryKey(Map.of("key", "stored"));
                assertThat(table.getRawValue(key)).isNotEmpty();
                var configuredCoordinator =
                        org.mockito.Mockito.mock(
                                io.github.rawwise.backend.server.txn.ServerTxnCoordinator.class);
                var coordinated =
                        new RawWiseDataSource.RawWiseBatchWrite(
                                warehouse,
                                storeId,
                                TABLE_ID,
                                SparkSchemaConverter.toSparkSchema(SCHEMA),
                                META,
                                io.github.rawwise.governance.config.TxnEngineConfig.legacy(),
                                configuredCoordinator);
                assertThatThrownBy(() -> coordinated.createBatchWriterFactory(() -> 1))
                        .hasMessageContaining("staged write set");
                String shardSetting =
                        io.github.rawwise.governance.config.RawWiseOptions.ROUTING_SHARD_COUNT
                                .key();
                var conf = org.apache.spark.SparkEnv.get().conf();
                conf.set(shardSetting, "2");
                try {
                    assertThatThrownBy(() -> write.createBatchWriterFactory(() -> 2))
                            .hasMessageContaining("single shard");
                } finally {
                    conf.remove(shardSetting);
                }
            } finally {
                store.close();
            }
        } finally {
            spark.stop();
        }
    }

    @Test
    void plansBeforeAndAfterCommitReadTheirOwnBatchView() throws Exception {
        TableStore a = table("a");
        TableStore b = table("b");
        var refA = stage(a, 0, "a");
        var refB = stage(b, 1, "b");
        try (var ownerA = RawWiseDataSource.registerLocalBatchOwner("batch-scan-a", a);
                var ownerB = RawWiseDataSource.registerLocalBatchOwner("batch-scan-b", b)) {
            var before = scan(a);
            assertThat(before.planInputPartitions()).isEmpty();
            assertThat(decisions.create(marker(refA, refB))).isTrue();

            assertThat(read(before, before.planInputPartitions())).isEmpty();
            var after = scan(a);
            assertThat(read(after, after.planInputPartitions()))
                    .containsExactlyInAnyOrder("a", "b");
        }
    }

    @Test
    void failsPlanningOnUnavailableOwnerEvenWhenFilterWouldExcludeIt() throws Exception {
        TableStore a = table("a");
        var refA = stage(a, 0, "a");
        var refB = ref(1, "b");
        assertThat(decisions.create(marker(refA, refB))).isTrue();
        try (var owner = RawWiseDataSource.registerLocalBatchOwner("batch-scan-a", a)) {
            var scan = scan(a);
            scan.pushFilters(
                    new org.apache.spark.sql.sources.Filter[] {
                        new org.apache.spark.sql.sources.EqualTo("key", "a")
                    });
            assertThatThrownBy(scan::planInputPartitions)
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("batch-scan-b");
        }
        try (var ownerA = RawWiseDataSource.registerLocalBatchOwner("batch-scan-a", a);
                var ownerB =
                        RawWiseDataSource.registerLocalBatchOwner("batch-scan-b", table("empty"))) {
            assertThatThrownBy(scan(a)::planInputPartitions)
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining(refB.dataRefs().getFirst());
        }
    }

    @Test
    void executorFailsWhenPlannedOwnerBindingDisappears() throws Exception {
        TableStore a = table("a");
        TableStore b = table("b");
        assertThat(decisions.create(marker(stage(a, 0, "a"), stage(b, 1, "b")))).isTrue();
        var scan = scan(a);
        InputPartition[] partitions;
        try (var ownerA = RawWiseDataSource.registerLocalBatchOwner("batch-scan-a", a);
                var ownerB = RawWiseDataSource.registerLocalBatchOwner("batch-scan-b", b)) {
            partitions = scan.planInputPartitions();
            assertThat(read(scan, partitions)).containsExactlyInAnyOrder("a", "b");
        }
        try (var replacement = RawWiseDataSource.registerLocalBatchOwner("batch-scan-a", a)) {
            assertThatThrownBy(() -> read(scan, partitions))
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("owner");
        }
    }

    @Test
    void executorFailsWhenAPlannedShardIsClosed() throws Exception {
        TableStore a = table("a");
        TableStore b = table("b");
        var refA = stage(a, 0, "a");
        assertThat(decisions.create(marker(refA, stage(b, 1, "b")))).isTrue();
        try (var ownerA = RawWiseDataSource.registerLocalBatchOwner("batch-scan-a", a);
                var ownerB = RawWiseDataSource.registerLocalBatchOwner("batch-scan-b", b)) {
            var scan = scan(a);
            var partitions = scan.planInputPartitions();
            a.getPendingInstance(refA.dataRefs().getFirst()).close();
            assertThatThrownBy(() -> read(scan, partitions))
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining(refA.dataRefs().getFirst());
        }
    }

    @Test
    void executorFailsOnUndecodableStagedRow() throws Exception {
        TableStore a = table("a");
        TableStore b = table("b");
        var refA = stage(a, 0, "a", NullableValueCodec.encode(new byte[] {1, 2, 3}));
        assertThat(decisions.create(marker(refA, stage(b, 1, "b")))).isTrue();
        try (var ownerA = RawWiseDataSource.registerLocalBatchOwner("batch-scan-a", a);
                var ownerB = RawWiseDataSource.registerLocalBatchOwner("batch-scan-b", b)) {
            var scan = scan(a);
            var partitions = scan.planInputPartitions();
            assertThatThrownBy(() -> read(scan, partitions))
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining(refA.dataRefs().getFirst());
        }
    }

    private RawWiseDataSource.RawWiseScanBuilder scan(TableStore normal) {
        return new RawWiseDataSource.RawWiseScanBuilder(
                tempDir.toString(),
                "spark",
                TABLE_ID,
                SparkSchemaConverter.toSparkSchema(SCHEMA),
                META,
                (path, store, table) ->
                        normal.currentDataBlocks().stream()
                                .filter(
                                        block ->
                                                block.visibility()
                                                        == io.github.rawwise.engine.storage.block
                                                                .DataBlock.Visibility.PENDING)
                                .toList(),
                decisions);
    }

    private static List<String> read(
            RawWiseDataSource.RawWiseScanBuilder scan, InputPartition[] partitions)
            throws IOException {
        var rows = new ArrayList<String>();
        var factory = scan.createReaderFactory();
        for (InputPartition partition : partitions) {
            try (var reader = factory.createReader(partition)) {
                while (reader.next()) rows.add(reader.get().getUTF8String(0).toString());
            }
        }
        return rows;
    }

    private TableStore table(String owner) {
        try {
            var path = Files.createDirectories(tempDir.resolve(owner));
            var table =
                    new TableStore(
                            TABLE_ID, 1, new DefaultKeyCodec(), () -> (id, version) -> SCHEMA);
            table.addWritableInstance(new LmdbInstance(owner, path, 16L * 1024 * 1024, 5));
            tables.add(table);
            return table;
        } catch (IOException e) {
            throw new java.io.UncheckedIOException(e);
        }
    }

    private static ShardRef stage(TableStore table, int shard, String id) throws IOException {
        byte[] key = table.getKeyCodec().encodePrimaryKey(Map.of("key", id));
        var record =
                Records.create(
                        Records.keyOf(key),
                        new DefaultBody(SCHEMA, new Object[] {id}),
                        1,
                        1,
                        1,
                        Record.Kind.INSERT,
                        true,
                        false,
                        ImmutabilitySource.DEFAULT);
        return stage(
                table, shard, id, NullableValueCodec.encode(table.getRecordCodec().encode(record)));
    }

    private static ShardRef stage(TableStore table, int shard, String id, byte[] value)
            throws IOException {
        var ref = ref(shard, id);
        String instanceId = ref.dataRefs().getFirst();
        byte[] key = table.getKeyCodec().encodePrimaryKey(Map.of("key", id));
        var receipt =
                BatchShardStage.newBuilder()
                        .setShard(
                                BatchShardIdentity.newBuilder()
                                        .setTableId(TABLE_ID)
                                        .setBatchId(BATCH_ID)
                                        .setShardId(shard)
                                        .setRoutingEpoch(1))
                        .setInstanceId(instanceId)
                        .setWriteSetDigest(ByteString.copyFrom(new byte[32]))
                        .build();
        DynamicMmapStoreLmdbOps.stageShard(
                table, instanceId, List.of(key), List.of(value), receipt.toByteArray(), () -> {});
        return ref;
    }

    private static ShardRef ref(int shard, String id) {
        return new ShardRef(
                shard,
                shard,
                "batch-scan-" + id,
                "1",
                List.of("batch-shard-" + id.repeat(64)),
                1,
                0,
                0,
                "00".repeat(32),
                ShardStatus.DATA_DURABLE);
    }

    private static GlobalCommitMarker marker(ShardRef... refs) {
        return new GlobalCommitMarker(
                "v1",
                "rawwise",
                "default",
                "batch_scan",
                BATCH_ID,
                2,
                2,
                0,
                0,
                MarkerState.COMMITTED,
                1,
                1,
                new WriterInfo("test", "local", "test"),
                List.of(refs),
                "",
                BATCH_ID,
                0);
    }
}
