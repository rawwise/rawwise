package io.github.rawwise.engine.txn.orchestrate;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

import io.github.rawwise.backend.routing.RoutingCoordinator;
import io.github.rawwise.backend.server.txn.DefaultServerTxnCoordinator;
import io.github.rawwise.backend.wal.DefaultWALRecord;
import io.github.rawwise.backend.wal.LocalWALWriter;
import io.github.rawwise.backend.wal.NwlWALReader;
import io.github.rawwise.backend.wal.TxnWALRecord;
import io.github.rawwise.backend.wal.TxnWALRecordCodec;
import io.github.rawwise.backend.wal.WALRecord;
import io.github.rawwise.backend.wal.WALRecordCodec;
import io.github.rawwise.backend.wal.WALWriter;
import io.github.rawwise.engine.storage.DurabilityLevel;
import io.github.rawwise.engine.storage.LmdbInstance;
import io.github.rawwise.engine.storage.RecoveryManager;
import io.github.rawwise.engine.storage.StorageManager;
import io.github.rawwise.engine.storage.spi.StorageRegistry;
import io.github.rawwise.engine.storage.writer.WriteResult;
import io.github.rawwise.engine.txn.ingest.BatchState;
import io.github.rawwise.engine.txn.ingest.CommitLedger;
import io.github.rawwise.engine.txn.ingest.LeaseInfo;
import io.github.rawwise.engine.txn.ingest.MetastoreCommitLedgerStore;
import io.github.rawwise.engine.txn.ingest.MetastoreGlobalCommitMarkerStore;
import io.github.rawwise.governance.config.RawWiseConfig;
import io.github.rawwise.metastore.InMemoryMetastore;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BiConsumer;
import java.util.function.Function;
import org.apache.hadoop.conf.Configuration;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.ResourceLock;
import org.junit.jupiter.api.parallel.Resources;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

class RecoveryEvidenceP0Test {
    private static final String TABLE = "db.table";
    private static final byte[] KEY = {1};
    private static final byte[] OLD = {2};
    private static final byte[] NEW = {3};
    @TempDir Path tempDir;
    private StorageManager storage;
    private LmdbInstance instance;
    private WALWriter decisions;
    private BiConsumer<String, Long> versions;
    private byte[] value;

    @BeforeEach
    @SuppressWarnings("unchecked")
    void setUp() throws Exception {
        StorageRegistry.registerDefaults();
        storage = new StorageManager(tempDir.toString(), null, RawWiseConfig.empty());
        instance = mock(LmdbInstance.class);
        decisions = mock(WALWriter.class);
        versions = mock(BiConsumer.class);
        value = OLD.clone();
        when(instance.put(any(byte[].class), any(byte[].class)))
                .thenAnswer(
                        invocation -> {
                            value = ((byte[]) invocation.getArgument(1)).clone();
                            return LmdbInstance.PutStatus.SUCCESS;
                        });
        when(decisions.write(any())).thenReturn(WriteResult.SUCCESS);
    }

    @AfterEach
    void close() {
        storage.close();
    }

    @ParameterizedTest
    @ValueSource(strings = {"missing", "false", "null", "exception"})
    void unknownPreparedDecisionRetainsEvidence(String decision) throws Exception {
        writeTxn(prepared(1));
        var evidence = snapshot();
        assertThatThrownBy(
                        () ->
                                manager(DurabilityLevel.NODE)
                                        .recoverWithTxnBoundaries(
                                                checker(decision), decisions, versions))
                .isInstanceOf(IllegalStateException.class);
        assertPreserved(evidence);
    }

    @ParameterizedTest
    @CsvSource({"NODE,true", "NODE,false", "PROCESS,true", "PROCESS,false"})
    void ordinaryRecoveryRejectsTxnRecordsBeforeReplayOrCleanup(
            DurabilityLevel durability, boolean failOnError) throws Exception {
        List<byte[]> records = new ArrayList<>();
        records.add(WALRecordCodec.encode(TABLE, KEY, NEW));
        for (TxnWALRecord record : prepared(1)) records.add(TxnWALRecordCodec.encode(record));
        writeRaw(records);
        var evidence = snapshot();
        assertThatThrownBy(() -> manager(durability).recoverFromWAL(failOnError))
                .isInstanceOf(IllegalStateException.class);
        assertPreserved(evidence);
    }

    @ParameterizedTest
    @CsvSource({
        "legacy,prepared",
        "legacy,commit",
        "empty,prepared",
        "empty,commit",
        "abort,prepared",
        "abort,commit"
    })
    void mixedInputIsRejectedBeforeCheckerOrMutations(String extra, String decision)
            throws Exception {
        Path walPath = tempDir.resolve("wal");
        try (LocalWALWriter writer = new LocalWALWriter("p0", walPath.toString(), 1024 * 1024, 0)) {
            writer.write(
                    new DefaultWALRecord(
                            1,
                            extra.equals("legacy")
                                    ? WALRecordCodec.encode(TABLE, KEY, NEW)
                                    : new byte[0],
                            1,
                            -1,
                            TABLE,
                            extra.equals("abort") ? "ABORT" : "DATA"));
            writer.write(
                    new DefaultWALRecord(
                            2,
                            TxnWALRecordCodec.encode(
                                    TxnWALRecord.data(1, TABLE, KEY, NEW, "INSERT")),
                            1,
                            -1,
                            TABLE,
                            "DATA"));
            TxnWALRecord boundary =
                    decision.equals("prepared")
                            ? TxnWALRecord.prepared(1, TABLE, 100)
                            : TxnWALRecord.commit(1, TABLE, 100, 0);
            writer.write(
                    new DefaultWALRecord(
                            3, TxnWALRecordCodec.encode(boundary), 1, -1, TABLE, "DATA"));
            writer.forceSync();
        }
        try (NwlWALReader reader = new NwlWALReader(walPath.toString(), new Configuration())) {
            assertThat(reader.readUnflushed()).hasSize(3);
        }
        var evidence = snapshot();
        AtomicInteger queries = new AtomicInteger();
        assertThatThrownBy(
                        () ->
                                manager(DurabilityLevel.NODE)
                                        .recoverWithTxnBoundaries(
                                                id -> {
                                                    queries.incrementAndGet();
                                                    return true;
                                                },
                                                decisions,
                                                versions))
                .isInstanceOf(IllegalStateException.class);
        assertThat(queries).hasValue(0);
        assertPreserved(evidence);
    }

    @Test
    void secondRecoveryFailureStillRetainsEvidenceThenConfirmedCommitReplaysOnce()
            throws Exception {
        writeTxn(prepared(1));
        var evidence = snapshot();
        RecoveryManager manager = manager(DurabilityLevel.NODE);
        for (int attempt = 0; attempt < 2; attempt++) {
            assertThatThrownBy(
                            () ->
                                    manager.recoverWithTxnBoundaries(
                                            id -> false, decisions, versions))
                    .isInstanceOf(IllegalStateException.class);
            assertPreserved(evidence);
        }
        AtomicInteger queries = new AtomicInteger();
        manager.recoverWithTxnBoundaries(id -> queries.incrementAndGet() == 1, decisions, versions);
        assertThat(queries).hasValue(1);
        assertThat(value).containsExactly(NEW);
        verify(instance).put(KEY, NEW);
        var record = org.mockito.ArgumentCaptor.forClass(WALRecord.class);
        verify(decisions).write(record.capture());
        assertThat(TxnWALRecordCodec.decode(record.getValue().value()).type())
                .isEqualTo(TxnWALRecord.Type.TXN_COMMIT);
        verify(decisions).forceSync();
        verify(versions).accept(TABLE, 100L);
        assertThat(snapshot()).isEmpty();
    }

    @ParameterizedTest
    @ValueSource(strings = {"prepared", "begin", "data", "conflict", "decode"})
    void allGroupsArePreflightedBeforeAnyMutation(String unresolved) throws Exception {
        List<TxnWALRecord> records = new ArrayList<>(prepared(1));
        records.add(TxnWALRecord.data(2, TABLE, KEY, NEW, "INSERT"));
        records.add(TxnWALRecord.commit(2, TABLE, 100, 0));
        switch (unresolved) {
            case "prepared" -> records.addAll(prepared(3));
            case "begin" -> records.add(TxnWALRecord.begin(3, List.of(TABLE), "SNAPSHOT", 1, 0));
            case "data" -> records.add(TxnWALRecord.data(3, TABLE, KEY, NEW, "INSERT"));
            case "conflict" -> {
                records.add(TxnWALRecord.commit(3, TABLE, 100, 0));
                records.add(TxnWALRecord.abort(3, TABLE));
            }
            default -> {}
        }
        List<byte[]> encoded = new ArrayList<>();
        for (TxnWALRecord record : records) encoded.add(TxnWALRecordCodec.encode(record));
        if (unresolved.equals("decode"))
            encoded.add(new byte[] {WALRecordCodec.RECORD_TYPE_TXN_DATA});
        writeRaw(encoded);
        var evidence = snapshot();
        assertThatThrownBy(
                        () ->
                                manager(DurabilityLevel.NODE)
                                        .recoverWithTxnBoundaries(
                                                id -> id != 3, decisions, versions))
                .isInstanceOf(IllegalStateException.class);
        assertPreserved(evidence);
    }

    @ParameterizedTest
    @ValueSource(
            strings = {
                "put-status",
                "put-exception",
                "missing-instance",
                "wal-write",
                "wal-result",
                "wal-null",
                "wal-empty",
                "wal-sync",
                "version"
            })
    void publicTxnRecoveryFailurePropagatesAndRetainsWal(String failure) throws Exception {
        writeTxn(prepared(1));
        var evidence = snapshot();
        RecoveryManager manager = manager(DurabilityLevel.NODE);
        switch (failure) {
            case "put-status" ->
                    when(instance.put(any(), any())).thenReturn(LmdbInstance.PutStatus.MAP_FULL);
            case "put-exception" ->
                    when(instance.put(any(), any()))
                            .thenThrow(new IllegalStateException("put failed"));
            case "missing-instance" -> manager = manager(DurabilityLevel.NODE, null);
            case "wal-write" ->
                    when(decisions.write(any())).thenThrow(new IOException("write failed"));
            case "wal-result" -> when(decisions.write(any())).thenReturn(WriteResult.FAILURE);
            case "wal-null" -> when(decisions.write(any())).thenReturn(null);
            case "wal-empty" -> when(decisions.write(any())).thenReturn(new WriteResult(0, 0));
            case "wal-sync" -> doThrow(new IOException("sync failed")).when(decisions).forceSync();
            case "version" ->
                    doThrow(new IllegalStateException("version failed"))
                            .when(versions)
                            .accept(any(), any());
            default -> throw new AssertionError(failure);
        }
        RecoveryManager recovering = manager;
        assertThatThrownBy(
                        () -> recovering.recoverWithTxnBoundaries(id -> true, decisions, versions))
                .isInstanceOf(IllegalStateException.class);
        assertThat(snapshot()).containsExactlyElementsOf(evidence);
    }

    @Test
    void ordinaryRecoveryWithoutTxnRecordsStillReplaysAndCleansUp() throws Exception {
        writeRaw(List.of(WALRecordCodec.encode(TABLE, KEY, NEW)));
        manager(DurabilityLevel.NODE).recoverFromWAL();
        assertThat(value).containsExactly(NEW);
        verify(instance).put(KEY, NEW);
        assertThat(snapshot()).isEmpty();
        verifyNoInteractions(decisions, versions);
    }

    @Test
    void explicitAbortIsNotReplayedOrChecked() throws Exception {
        writeTxn(
                List.of(
                        TxnWALRecord.data(1, TABLE, KEY, NEW, "INSERT"),
                        TxnWALRecord.abort(1, TABLE)));
        manager(DurabilityLevel.NODE)
                .recoverWithTxnBoundaries(
                        id -> {
                            throw new AssertionError("not needed");
                        },
                        decisions,
                        versions);
        verifyNoInteractions(instance, decisions, versions);
        assertThat(value).containsExactly(OLD);
        assertThat(snapshot()).isEmpty();
    }

    @Test
    void fastPathDeleteReplaysTombstoneInsteadOfResurrectingOldValue() throws Exception {
        writeFastPath(
                List.of(
                        TxnWALRecord.fastpathWrite(100, TABLE, KEY, NEW, "INSERT"),
                        TxnWALRecord.fastpathWrite(101, TABLE, KEY, null, "DELETE")));
        fastPathManager(instance).recoverFastPathFromWAL();
        assertThat(io.github.rawwise.engine.storage.codec.NullableValueCodec.isTombstone(value))
                .isTrue();
    }

    @Test
    void fastPathMissingTargetBlocksRecoveryAndRetainsWal() throws Exception {
        writeFastPath(List.of(TxnWALRecord.fastpathWrite(100, TABLE, KEY, NEW, "INSERT")));
        Path walPath = tempDir.resolve("wal/fastpath");
        assertThatThrownBy(() -> fastPathManager(null).recoverFastPathFromWAL())
                .isInstanceOf(IllegalStateException.class);
        try (NwlWALReader reader =
                new NwlWALReader(walPath.toString(), new Configuration(), true)) {
            assertThat(reader.readAll()).hasSize(1);
        }
    }

    @Test
    void fastPathMalformedRecordBlocksRecoveryBeforeAnyMutation() throws Exception {
        Path walPath = tempDir.resolve("wal/fastpath");
        try (LocalWALWriter writer =
                new LocalWALWriter("fastpath", walPath.toString(), 1048576, 0)) {
            writer.write(
                    new DefaultWALRecord(
                            1,
                            TxnWALRecordCodec.encode(
                                    TxnWALRecord.fastpathWrite(100, TABLE, KEY, NEW, "INSERT")),
                            1,
                            100,
                            TABLE,
                            "DATA"));
            writer.write(
                    new DefaultWALRecord(
                            2,
                            new byte[] {WALRecordCodec.RECORD_TYPE_TXN_DATA},
                            1,
                            101,
                            TABLE,
                            "DATA"));
            writer.forceSync();
        }
        assertThatThrownBy(() -> fastPathManager(instance).recoverFastPathFromWAL())
                .isInstanceOf(IllegalStateException.class);
        verifyNoInteractions(instance);
    }

    @ParameterizedTest
    @ValueSource(strings = {"read-only", "writable", "pending"})
    void fastPathReplayMustNotShadowUnorderedValueInAnotherInstance(String location)
            throws Exception {
        writeFastPath(List.of(TxnWALRecord.fastpathWrite(100, TABLE, KEY, NEW, "INSERT")));
        var table = mock(io.github.rawwise.engine.storage.table.TableStore.class);
        var other = mock(LmdbInstance.class);
        when(other.get(KEY)).thenReturn(OLD);
        if ("pending".equals(location)) {
            when(table.pendingInstances()).thenReturn(java.util.Map.of("pending", other));
        } else {
            when(table.getAllInstancesDescending()).thenReturn(List.of(instance, other));
        }
        var recovery =
                new RecoveryManager(
                        RecoveryManager.RecoveryContext.builder()
                                .storageManager(storage)
                                .basePath(tempDir.toString())
                                .instanceMappedBytes(1048576)
                                .hadoopConf(new Configuration())
                                .durabilityLevel(DurabilityLevel.NODE)
                                .tableStoreFactory(id -> table)
                                .currentWritableProvider(id -> instance)
                                .build());
        assertThatThrownBy(recovery::recoverFastPathFromWAL)
                .isInstanceOf(IllegalStateException.class);
        verify(instance, never()).put(any(), any());
        verify(other, never()).put(any(), any());
        try (var reader =
                new NwlWALReader(
                        tempDir.resolve("wal/fastpath").toString(), new Configuration(), true)) {
            assertThat(reader.readAll()).hasSize(1);
        }
    }

    private RecoveryManager fastPathManager(LmdbInstance writable) {
        return new RecoveryManager(
                RecoveryManager.RecoveryContext.builder()
                        .storageManager(storage)
                        .basePath(tempDir.toString())
                        .instanceMappedBytes(1048576)
                        .hadoopConf(new Configuration())
                        .durabilityLevel(DurabilityLevel.NODE)
                        .tableStoreFactory(
                                id -> mock(io.github.rawwise.engine.storage.table.TableStore.class))
                        .currentWritableProvider(id -> writable)
                        .build());
    }

    private void writeFastPath(List<TxnWALRecord> records) throws Exception {
        try (LocalWALWriter writer =
                new LocalWALWriter(
                        "fastpath", tempDir.resolve("wal/fastpath").toString(), 1048576, 0)) {
            long sequence = 0;
            for (TxnWALRecord record : records) {
                writer.write(
                        new DefaultWALRecord(
                                ++sequence,
                                TxnWALRecordCodec.encode(record),
                                1,
                                record.commitTs(),
                                TABLE,
                                "DATA"));
            }
            writer.forceSync();
        }
    }

    @ParameterizedTest
    @CsvSource({"en, flink", "tr, flınk"})
    @ResourceLock(Resources.LOCALE)
    void flinkRetryableCommitSurvivesBackendStartupAndCommitterRestart(
            String language, String prefix) throws Exception {
        Locale previous = Locale.getDefault();
        try {
            Locale.setDefault(Locale.forLanguageTag(language));
            assertFlinkRetryAfterBackendStartup(prefix);
        } finally {
            Locale.setDefault(previous);
        }
    }

    @SuppressWarnings("unchecked")
    private void assertFlinkRetryAfterBackendStartup(String prefix) throws Exception {
        var metastore = new InMemoryMetastore();
        var ledgerStore = new MetastoreCommitLedgerStore(metastore);
        var identity =
                io.github.rawwise.backend.flink.WriterIdentity.flink(
                        "job-ckpt9-attempt3", TABLE, 0, 0);
        var sink = mock(io.github.rawwise.engine.storage.ingestion.IngestionDataSink.class);
        org.mockito.Mockito.doThrow(
                        new io.github.rawwise.engine.storage.ingestion.SinkRetryableException(
                                "retry"))
                .doNothing()
                .when(sink)
                .commit(
                        any(),
                        any(),
                        org.mockito.ArgumentMatchers.anyLong(),
                        org.mockito.ArgumentMatchers.anyLong());
        var committable =
                new io.github.rawwise.backend.flink.RawWiseCommittable(
                        TABLE, List.of("pending"), 42, 7, 1, 1, 1, 100);
        org.apache.flink.api.connector.sink2.Committer.CommitRequest<
                        io.github.rawwise.backend.flink.RawWiseCommittable>
                request = mock(org.apache.flink.api.connector.sink2.Committer.CommitRequest.class);
        when(request.getCommittable()).thenReturn(committable);
        new io.github.rawwise.backend.flink.RawWiseFlinkCommitter(sink, identity, ledgerStore)
                .commit(List.of(request));
        verify(request).retryLater();
        String idempotencyKey = prefix + "-job-ckpt9-attempt3-7-0";
        CommitLedger pending = ledgerStore.load(idempotencyKey).orElseThrow();
        assertThat(pending.state()).isEqualTo(BatchState.DATA_DURABLE);

        new DefaultServerTxnCoordinator(
                        Map.of(),
                        mock(RoutingCoordinator.class),
                        1,
                        ledgerStore,
                        new MetastoreGlobalCommitMarkerStore(metastore))
                .recoverOnStartup();
        assertThat(ledgerStore.load(idempotencyKey)).contains(pending);

        new io.github.rawwise.backend.flink.RawWiseFlinkCommitter(sink, identity, ledgerStore)
                .commit(List.of(request));
        assertThat(ledgerStore.load(idempotencyKey).orElseThrow().state())
                .isEqualTo(BatchState.COMMITTED);
        verify(sink, org.mockito.Mockito.times(2))
                .commit(
                        any(),
                        any(),
                        org.mockito.ArgumentMatchers.anyLong(),
                        org.mockito.ArgumentMatchers.anyLong());
    }

    @ParameterizedTest
    @ValueSource(strings = {"flink-job-ckpt7-attempt0", "flink-other-job-7-0"})
    void backendStartupStillRejectsUnresolvedFlinkLookingLedger(String idempotencyKey)
            throws Exception {
        var metastore = new InMemoryMetastore();
        var ledgerStore = new MetastoreCommitLedgerStore(metastore);
        var ledger =
                CommitLedger.open(
                                idempotencyKey,
                                "flink-job-ckpt7-attempt0",
                                TABLE,
                                1,
                                0,
                                new LeaseInfo("backend", 0, 1))
                        .withState(BatchState.SHARDS_PREPARED)
                        .withState(BatchState.DATA_DURABLE);
        assertThat(ledgerStore.save(ledger)).isTrue();
        var backend =
                new DefaultServerTxnCoordinator(
                        Map.of(),
                        mock(RoutingCoordinator.class),
                        1,
                        ledgerStore,
                        new MetastoreGlobalCommitMarkerStore(metastore));

        assertThatThrownBy(backend::recoverOnStartup)
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("failed=1");
        assertThat(ledgerStore.load(idempotencyKey)).contains(ledger);
    }

    @Test
    @SuppressWarnings("unchecked")
    void flinkAbortMustPreserveUncertainSinkCommitForRecovery() throws Exception {
        var ledgerStore =
                new io.github.rawwise.engine.txn.ingest.MetastoreCommitLedgerStore(
                        new io.github.rawwise.metastore.InMemoryMetastore());
        var identity = io.github.rawwise.backend.flink.WriterIdentity.flink("job", TABLE, 0, 0);
        var state = new AtomicInteger();
        var sink = mock(io.github.rawwise.engine.storage.ingestion.IngestionDataSink.class);
        doAnswer(
                        call -> {
                            state.set(1);
                            throw new io.github.rawwise.engine.storage.ingestion
                                    .SinkRetryableException("lost acknowledgement");
                        })
                .when(sink)
                .commit(any(), any(), anyLong(), anyLong());
        doAnswer(
                        call -> {
                            state.set(0);
                            return null;
                        })
                .when(sink)
                .rollback(any(), any(), anyLong());
        org.apache.flink.api.connector.sink2.Committer.CommitRequest<
                        io.github.rawwise.backend.flink.RawWiseCommittable>
                request = mock(org.apache.flink.api.connector.sink2.Committer.CommitRequest.class);
        when(request.getCommittable())
                .thenReturn(
                        new io.github.rawwise.backend.flink.RawWiseCommittable(
                                TABLE, List.of("pending"), 42, 7, 1, 1, 1, 100));
        var committer =
                new io.github.rawwise.backend.flink.RawWiseFlinkCommitter(
                        sink, identity, ledgerStore);
        committer.commit(List.of(request));
        committer.abort(List.of(request));
        assertThat(state).hasValue(1);
        assertThat(ledgerStore.load(identity.idempotencyKey(7)).orElseThrow().state())
                .isEqualTo(io.github.rawwise.engine.txn.ingest.BatchState.DATA_DURABLE);
    }

    @Test
    @SuppressWarnings("unchecked")
    void flinkLedgerReadFailureDoesNotBypassLedger() throws Exception {
        var ledgerStore = mock(io.github.rawwise.engine.txn.ingest.CommitLedgerStore.class);
        when(ledgerStore.load(any())).thenThrow(new java.io.IOException("ledger unavailable"));
        var identity = io.github.rawwise.backend.flink.WriterIdentity.flink("job", TABLE, 0, 0);
        var sink = mock(io.github.rawwise.engine.storage.ingestion.IngestionDataSink.class);
        org.apache.flink.api.connector.sink2.Committer.CommitRequest<
                        io.github.rawwise.backend.flink.RawWiseCommittable>
                request = mock(org.apache.flink.api.connector.sink2.Committer.CommitRequest.class);
        when(request.getCommittable())
                .thenReturn(
                        new io.github.rawwise.backend.flink.RawWiseCommittable(
                                TABLE, List.of("pending"), 42, 7, 1, 1, 1, 100));
        new io.github.rawwise.backend.flink.RawWiseFlinkCommitter(sink, identity, ledgerStore)
                .commit(List.of(request));
        verify(request).retryLater();
        verifyNoInteractions(sink);
    }

    @Test
    @SuppressWarnings("unchecked")
    void flinkLedgerSaveFailureDoesNotBypassLedger() throws Exception {
        var ledgerStore = mock(io.github.rawwise.engine.txn.ingest.CommitLedgerStore.class);
        when(ledgerStore.load(any())).thenReturn(java.util.Optional.empty());
        when(ledgerStore.save(any())).thenThrow(new java.io.IOException("ledger unavailable"));
        var identity = io.github.rawwise.backend.flink.WriterIdentity.flink("job", TABLE, 0, 0);
        var sink = mock(io.github.rawwise.engine.storage.ingestion.IngestionDataSink.class);
        org.apache.flink.api.connector.sink2.Committer.CommitRequest<
                        io.github.rawwise.backend.flink.RawWiseCommittable>
                request = mock(org.apache.flink.api.connector.sink2.Committer.CommitRequest.class);
        when(request.getCommittable())
                .thenReturn(
                        new io.github.rawwise.backend.flink.RawWiseCommittable(
                                TABLE, List.of("pending"), 42, 7, 1, 1, 1, 100));
        new io.github.rawwise.backend.flink.RawWiseFlinkCommitter(sink, identity, ledgerStore)
                .commit(List.of(request));
        verify(request).retryLater();
        verifyNoInteractions(sink);
    }

    @Test
    void ordinaryWalAbortOnlyCancelsItsOwnWriteAcrossInterleavingAndRestart() throws Exception {
        Path path = tempDir.resolve("wal");
        try (LocalWALWriter writer = new LocalWALWriter("ordinary", path.toString(), 1048576, 0)) {
            writer.write(
                    new DefaultWALRecord(
                            1, WALRecordCodec.encode(TABLE, KEY, NEW), 1, 91, TABLE, "DATA"));
            writer.write(
                    new DefaultWALRecord(
                            2, WALRecordCodec.encode(TABLE, KEY, OLD), 2, 92, TABLE, "DATA"));
            writer.write(new DefaultWALRecord(3, new byte[0], 3, 91, TABLE, "ABORT"));
            writer.forceSync();
        }
        RecoveryManager recovery = fastPathManager(instance);
        recovery.recoverFromWAL();
        assertThat(value).containsExactly(OLD);
        verify(instance, org.mockito.Mockito.never()).put(KEY, NEW);
    }

    @Test
    void ordinaryWalCorruptTailCannotDeleteRecoveryEvidence() throws Exception {
        Path path = tempDir.resolve("wal");
        try (LocalWALWriter writer = new LocalWALWriter("ordinary", path.toString(), 1048576, 0)) {
            writer.write(
                    new DefaultWALRecord(
                            1, WALRecordCodec.encode(TABLE, KEY, NEW), 1, 91, TABLE, "DATA"));
            writer.forceSync();
        }
        Path nwl;
        try (var paths = java.nio.file.Files.list(path)) {
            nwl = paths.filter(p -> p.toString().endsWith(".nwl")).findFirst().orElseThrow();
        }
        java.nio.file.Files.write(nwl, new byte[] {0, 0}, java.nio.file.StandardOpenOption.APPEND);
        assertThatThrownBy(() -> fastPathManager(instance).recoverFromWAL())
                .isInstanceOf(RuntimeException.class)
                .hasMessageContaining("Cannot read complete WAL history");
        verifyNoInteractions(instance);
        assertThat(java.nio.file.Files.exists(nwl)).isTrue();
    }

    @Test
    @SuppressWarnings("unchecked")
    void flinkLostLedgerAckMustNotBeHiddenByCheckpointCache() throws Exception {
        var durable =
                new io.github.rawwise.engine.txn.ingest.MetastoreCommitLedgerStore(
                        new io.github.rawwise.metastore.InMemoryMetastore());
        var ledgerStore = org.mockito.Mockito.spy(durable);
        var identity = io.github.rawwise.backend.flink.WriterIdentity.flink("job", TABLE, 0, 0);
        org.mockito.Mockito.doThrow(new java.io.IOException("lost ack"))
                .doCallRealMethod()
                .when(ledgerStore)
                .updateState(
                        identity.idempotencyKey(7),
                        io.github.rawwise.engine.txn.ingest.BatchState.GLOBAL_MARKER_COMMITTED);
        var sink = mock(io.github.rawwise.engine.storage.ingestion.IngestionDataSink.class);
        org.apache.flink.api.connector.sink2.Committer.CommitRequest<
                        io.github.rawwise.backend.flink.RawWiseCommittable>
                request = mock(org.apache.flink.api.connector.sink2.Committer.CommitRequest.class);
        when(request.getCommittable())
                .thenReturn(
                        new io.github.rawwise.backend.flink.RawWiseCommittable(
                                TABLE, List.of("pending"), 42, 7, 1, 1, 1, 100));
        var committer =
                new io.github.rawwise.backend.flink.RawWiseFlinkCommitter(
                        sink, identity, ledgerStore);
        committer.commit(List.of(request));
        verify(request).retryLater();
        committer.commit(List.of(request));
        assertThat(ledgerStore.load(identity.idempotencyKey(7)).orElseThrow().state())
                .isEqualTo(io.github.rawwise.engine.txn.ingest.BatchState.COMMITTED);
    }

    @Test
    void fastPathProcessHaltDuringRecoveryCanRecoverAgain() throws Exception {
        runCrashWorker("write", 73);
        runCrashWorker("interrupt-recovery", 75);
        LmdbInstance partial = new LmdbInstance("crash-data", tempDir, 16L * 1024 * 1024);
        try {
            assertThat(
                            (partial.get(KEY) == null ? 0 : 1)
                                    + (partial.get(new byte[] {9}) == null ? 0 : 1))
                    .isEqualTo(1);
        } finally {
            partial.close();
        }
        runCrashWorker("recover", 74);
        runCrashWorker("recover", 74);
        LmdbInstance real = new LmdbInstance("crash-data", tempDir, 16L * 1024 * 1024);
        try {
            assertThat(
                            io.github.rawwise.engine.storage.codec.NullableValueCodec.isTombstone(
                                    real.get(KEY)))
                    .isTrue();
        } finally {
            real.close();
        }
    }

    private void runCrashWorker(String mode, int expectedExit) throws Exception {
        Path log = tempDir.resolve("process-" + mode + ".log");
        Process process =
                new ProcessBuilder(
                                Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                                "--add-opens=java.base/java.nio=ALL-UNNAMED",
                                "--add-opens=java.base/sun.nio.ch=ALL-UNNAMED",
                                "--add-exports=java.base/sun.nio.ch=ALL-UNNAMED",
                                "-cp",
                                System.getProperty(
                                        "surefire.test.class.path",
                                        System.getProperty("java.class.path")),
                                CrashWorker.class.getName(),
                                mode,
                                tempDir.toString())
                        .redirectErrorStream(true)
                        .redirectOutput(log.toFile())
                        .start();
        if (!process.waitFor(30, java.util.concurrent.TimeUnit.SECONDS)) {
            process.destroyForcibly();
            throw new AssertionError("Crash worker timed out: " + mode);
        }
        assertThat(process.exitValue())
                .withFailMessage(
                        () -> {
                            try {
                                return java.nio.file.Files.readString(log);
                            } catch (Exception e) {
                                return e.toString();
                            }
                        })
                .isEqualTo(expectedExit);
    }

    public static class CrashWorker {
        public static void main(String[] args) throws Exception {
            Path base = Path.of(args[1]);
            if ("write".equals(args[0])) {
                LocalWALWriter writer =
                        new LocalWALWriter(
                                "fastpath", base.resolve("wal/fastpath").toString(), 1048576, 0);
                writer.write(
                        new DefaultWALRecord(
                                1,
                                TxnWALRecordCodec.encode(
                                        TxnWALRecord.fastpathWrite(100, TABLE, KEY, NEW, "INSERT")),
                                1,
                                100,
                                TABLE,
                                "DATA"));
                writer.write(
                        new DefaultWALRecord(
                                2,
                                TxnWALRecordCodec.encode(
                                        TxnWALRecord.fastpathWrite(
                                                101, TABLE, KEY, null, "DELETE")),
                                2,
                                101,
                                TABLE,
                                "DATA"));
                writer.write(
                        new DefaultWALRecord(
                                3,
                                TxnWALRecordCodec.encode(
                                        TxnWALRecord.fastpathWrite(
                                                102, TABLE, new byte[] {9}, NEW, "INSERT")),
                                3,
                                102,
                                TABLE,
                                "DATA"));
                writer.forceSync();
                Runtime.getRuntime().halt(73);
            }
            LmdbInstance real = new LmdbInstance("crash-data", base, 16L * 1024 * 1024);
            LmdbInstance target = real;
            if ("interrupt-recovery".equals(args[0])) {
                target = mock(LmdbInstance.class);
                when(target.get(any()))
                        .thenAnswer(invocation -> real.get(invocation.getArgument(0)));
                when(target.put(any(), any()))
                        .thenAnswer(
                                invocation -> {
                                    var status =
                                            real.put(
                                                    invocation.getArgument(0),
                                                    invocation.getArgument(1));
                                    if (status != LmdbInstance.PutStatus.SUCCESS) {
                                        throw new AssertionError(
                                                "Crash point requires a durable write");
                                    }
                                    Runtime.getRuntime().halt(75);
                                    return status;
                                });
            }
            LmdbInstance replayTarget = target;
            StorageManager storage = mock(StorageManager.class);
            when(storage.localDirectoryExists(any()))
                    .thenAnswer(
                            invocation ->
                                    java.nio.file.Files.isDirectory(
                                            Path.of((String) invocation.getArgument(0))));
            RecoveryManager recovery =
                    new RecoveryManager(
                            RecoveryManager.RecoveryContext.builder()
                                    .storageManager(storage)
                                    .basePath(base.toString())
                                    .instanceMappedBytes(16L * 1024 * 1024)
                                    .hadoopConf(new Configuration())
                                    .durabilityLevel(DurabilityLevel.NODE)
                                    .currentWritableProvider(id -> replayTarget)
                                    .tableStoreFactory(
                                            id ->
                                                    mock(
                                                            io.github.rawwise.engine.storage.table
                                                                    .TableStore.class))
                                    .build());
            recovery.recoverFastPathFromWAL();
            if (!io.github.rawwise.engine.storage.codec.NullableValueCodec.isTombstone(
                    real.get(KEY))) {
                throw new AssertionError("Recovered deletion is not durable");
            }
            if (!java.util.Arrays.equals(real.get(new byte[] {9}), NEW)) {
                throw new AssertionError("Recovery did not finish the remaining key");
            }
            Runtime.getRuntime().halt(74);
        }
    }

    @Test
    void legacyUncorrelatedAbortMustBlockRatherThanCancelAllSuccessfulData() throws Exception {
        Path path = tempDir.resolve("wal");
        try (LocalWALWriter writer = new LocalWALWriter("ordinary", path.toString(), 1048576, 0)) {
            writer.write(
                    new DefaultWALRecord(
                            1, WALRecordCodec.encode(TABLE, KEY, OLD), 1, -1, TABLE, "DATA"));
            writer.write(
                    new DefaultWALRecord(
                            2, WALRecordCodec.encode(TABLE, KEY, NEW), 2, -1, TABLE, "DATA"));
            writer.write(new DefaultWALRecord(3, new byte[0], 3, -1, TABLE, "ABORT"));
            writer.forceSync();
        }
        assertThatThrownBy(() -> fastPathManager(instance).recoverFromWAL())
                .isInstanceOf(RuntimeException.class)
                .hasMessageContaining("blocking startup");
        verifyNoInteractions(instance);
        try (NwlWALReader reader = new NwlWALReader(path.toString(), new Configuration(), true)) {
            assertThat(reader.readAll()).hasSize(3);
        }
    }

    @Test
    void recoveredTombstoneStopsRealPointReaderBeforeOlderInstance() throws Exception {
        var table = mock(io.github.rawwise.engine.storage.table.TableStore.class);
        var codec = mock(io.github.rawwise.engine.storage.table.key.KeyCodec.class);
        var index = mock(io.github.rawwise.engine.storage.table.RangeIndex.class);
        var find =
                mock(io.github.rawwise.model.op.Find.class, org.mockito.Mockito.RETURNS_DEEP_STUBS);
        LmdbInstance newest = mock(LmdbInstance.class);
        LmdbInstance older = mock(LmdbInstance.class);
        when(codec.encodePrimaryKey(any())).thenReturn(KEY);
        when(table.getRangeIndex()).thenReturn(index);
        when(index.isEmpty()).thenReturn(true);
        when(table.getAllInstancesDescending()).thenReturn(List.of(newest, older));
        when(newest.get(KEY))
                .thenReturn(
                        io.github.rawwise.engine.storage.codec.NullableValueCodec.encodeTombstone(
                                101));
        new io.github.rawwise.engine.storage.block.read.LmdbDataBlockReader(table, codec)
                .find(find, List.of());
        verify(older, org.mockito.Mockito.never()).get(any());
    }

    private Function<Long, Boolean> checker(String mode) {
        return switch (mode) {
            case "missing" -> null;
            case "false" -> id -> false;
            case "null" -> id -> null;
            case "exception" ->
                    id -> {
                        throw new IllegalStateException("unavailable");
                    };
            default -> throw new AssertionError(mode);
        };
    }

    private List<TxnWALRecord> prepared(long id) {
        return List.of(
                TxnWALRecord.data(id, TABLE, KEY, NEW, "INSERT"),
                TxnWALRecord.prepared(id, TABLE, 100));
    }

    private RecoveryManager manager(DurabilityLevel level) {
        return manager(level, instance);
    }

    private RecoveryManager manager(DurabilityLevel level, LmdbInstance writable) {
        return new RecoveryManager(
                RecoveryManager.RecoveryContext.builder()
                        .storageManager(storage)
                        .basePath(tempDir.toString())
                        .instanceMappedBytes(1024 * 1024)
                        .hadoopConf(new Configuration())
                        .durabilityLevel(level)
                        .tableStoreFactory(id -> null)
                        .currentWritableProvider(id -> writable)
                        .build());
    }

    private void writeTxn(List<TxnWALRecord> records) throws Exception {
        List<byte[]> encoded = new ArrayList<>();
        for (TxnWALRecord record : records) encoded.add(TxnWALRecordCodec.encode(record));
        writeRaw(encoded);
    }

    private void writeRaw(List<byte[]> records) throws Exception {
        try (LocalWALWriter writer =
                new LocalWALWriter("p0", tempDir.resolve("wal").toString(), 1024 * 1024, 0)) {
            long sequence = 0;
            for (byte[] record : records) {
                writer.write(new DefaultWALRecord(++sequence, record, 1, -1, TABLE, "DATA"));
            }
            writer.forceSync();
        }
        try (NwlWALReader reader =
                new NwlWALReader(tempDir.resolve("wal").toString(), new Configuration())) {
            assertThat(reader.readUnflushed()).hasSize(records.size());
        }
    }

    private List<byte[]> snapshot() throws IOException {
        List<byte[]> result = new ArrayList<>();
        try (var files = Files.list(tempDir.resolve("wal"))) {
            for (Path file : files.sorted().toList()) {
                if (file.toString().endsWith(".nwl")) result.add(Files.readAllBytes(file));
            }
        }
        return result;
    }

    private void assertPreserved(List<byte[]> evidence) throws IOException {
        assertThat(snapshot()).containsExactlyElementsOf(evidence);
        assertThat(value).containsExactly(OLD);
        verifyNoInteractions(instance, decisions, versions);
    }
}
