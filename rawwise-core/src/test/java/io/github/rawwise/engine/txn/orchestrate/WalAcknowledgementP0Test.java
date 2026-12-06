package io.github.rawwise.engine.txn.orchestrate;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import io.github.rawwise.backend.wal.DefaultWALRecord;
import io.github.rawwise.backend.wal.HdfsWALWriter;
import io.github.rawwise.backend.wal.WAL;
import io.github.rawwise.backend.wal.WALConfig;
import io.github.rawwise.backend.wal.WALConsumer;
import io.github.rawwise.backend.wal.WALEvent;
import io.github.rawwise.backend.wal.WALRecord;
import io.github.rawwise.backend.wal.WALWriteException;
import io.github.rawwise.backend.wal.WALWriter;
import io.github.rawwise.engine.storage.DurabilityLevel;
import io.github.rawwise.engine.storage.LmdbInstance;
import io.github.rawwise.engine.storage.RecoveryManager;
import io.github.rawwise.engine.storage.StorageManager;
import io.github.rawwise.engine.storage.writer.WriteResult;
import io.github.rawwise.engine.txn.IsolationLevel;
import io.github.rawwise.engine.txn.wal.TxnWALRecord;
import io.github.rawwise.engine.txn.wal.WalBackedTxnWALWriter;
import java.io.IOException;
import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FSDataOutputStream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class WalAcknowledgementP0Test {
    @TempDir Path directory;

    @Test
    void abortEvidenceMustWaitForDurableAcknowledgement() {
        WAL wal = mock(WAL.class);
        var writer = new io.github.rawwise.engine.txn.wal.WalBackedTxnWALWriter(wal);
        doThrow(new IllegalStateException("abort sync failed"))
                .when(wal)
                .append(any(WALRecord.class), org.mockito.ArgumentMatchers.eq(true));
        assertThatThrownBy(
                        () ->
                                writer.writeAbort(
                                        new io.github.rawwise.engine.txn.wal.TxnWALRecord.TxnAbort(
                                                42, "cancelled", 0)))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("abort sync failed");
        assertThat(writer.scan()).isEmpty();
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void durableSequenceWaitsForSuccessfulSync(boolean group) throws Exception {
        WALWriter writer = writer();
        WALConsumer consumer = consumer(group, 1, writer);
        CountDownLatch syncing = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        blockSync(writer, syncing, release);
        try (ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor()) {
            Future<?> event = executor.submit(() -> consume(consumer, 0, true));
            try {
                await(syncing);
                assertDurable(consumer, -1);
            } finally {
                release.countDown();
            }
            event.get(5, TimeUnit.SECONDS);
            assertDurable(consumer, 0);
        } finally {
            consumer.onShutdown();
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void syncFailureStopsWithoutAcknowledgementEvenAfterShutdown(boolean group) throws Exception {
        WALWriter writer = writer();
        WALConsumer consumer = consumer(group, 1, writer);
        AtomicInteger stopped = new AtomicInteger();
        consumer.setOnConsumerStopped(stopped::incrementAndGet);
        doThrow(new IOException("HDFS hsync failed")).doNothing().when(writer).forceSync();
        try {
            assertThatThrownBy(() -> consumer.onEvent(event(), 0, true))
                    .isInstanceOf(IOException.class);
            assertThat(consumer.isRunning()).isFalse();
            assertThat(stopped).hasValue(1);
            assertDurable(consumer, -1);
        } finally {
            consumer.onShutdown();
        }
        assertDurable(consumer, -1);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void failedWriteCannotBeSkippedByLaterEvents(boolean group) throws Exception {
        WALWriter writer = writer();
        WALConsumer consumer = consumer(group, 1, writer);
        when(writer.write(any()))
                .thenThrow(new IOException("HDFS down"))
                .thenReturn(WriteResult.SUCCESS);
        try {
            assertThatThrownBy(() -> consumer.onEvent(event(), 0, true))
                    .isInstanceOf(IOException.class);
            consumer.onEvent(event(), 1, true);
            assertThat(consumer.isRunning()).isFalse();
            assertThat(consumer.isHdfsUnavailable()).isTrue();
            assertDurable(consumer, -1);
            verify(writer).write(any());
            verify(writer, never()).forceSync();
        } finally {
            consumer.onShutdown();
        }
    }

    @Test
    void unsuccessfulWriteResultIsNotAcknowledged() throws Exception {
        for (WriteResult result : new WriteResult[] {WriteResult.FAILURE, new WriteResult(0, 0)}) {
            WALWriter writer = writer();
            when(writer.write(any())).thenReturn(result);
            WALConsumer consumer = consumer(false, 1, writer);
            try {
                assertThatThrownBy(() -> consumer.onEvent(event(), 0, true))
                        .isInstanceOf(IOException.class);
                assertThat(consumer.isRunning()).isFalse();
                assertDurable(consumer, -1);
            } finally {
                consumer.onShutdown();
            }
        }
    }

    @Test
    void groupBatchOnlyAcknowledgesAfterThresholdSync() throws Exception {
        WALWriter writer = writer();
        WALConsumer consumer = consumer(true, 2, writer);
        try {
            consumer.onEvent(event(), 0, true);
            assertDurable(consumer, -1);
            verify(writer, never()).forceSync();
            consumer.onEvent(event(), 1, true);
            assertDurable(consumer, 1);
        } finally {
            consumer.onShutdown();
        }
    }

    @Test
    void nonGroupBatchOnlyAcknowledgesAtEndOfBatch() throws Exception {
        WALWriter writer = writer();
        WALConsumer consumer = consumer(false, 2, writer);
        try {
            consumer.onEvent(event(), 0, false);
            assertDurable(consumer, -1);
            verify(writer, never()).forceSync();
            consumer.onEvent(event(), 1, true);
            assertDurable(consumer, 1);
        } finally {
            consumer.onShutdown();
        }
    }

    @Test
    void scheduledSyncFailureStopsConsumerAndNotifiesWaiter() throws Exception {
        WALWriter writer = writer();
        WALConsumer consumer =
                new WALConsumer(config(true, 100, 50), "BINARY", new Configuration());
        set(consumer, "writer", writer);
        CountDownLatch stopped = new CountDownLatch(1);
        consumer.setOnConsumerStopped(stopped::countDown);
        doThrow(new IOException("scheduled hsync failed")).when(writer).forceSync();
        consumer.onStart();
        try {
            consumer.onEvent(event(), 0, false);
            await(stopped);
            assertThat(consumer.isRunning()).isFalse();
            assertDurable(consumer, -1);
        } finally {
            consumer.onShutdown();
        }
    }

    @Test
    void timerSyncAndWriteAreSerializedWithoutDroppingPendingBatch() throws Exception {
        WALWriter writer = writer();
        WALConsumer consumer = consumer(true, 100, writer);
        consumer.onEvent(event(), 0, true);
        CountDownLatch syncing = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        CountDownLatch secondWrite = new CountDownLatch(1);
        blockSync(writer, syncing, release);
        when(writer.write(any()))
                .thenAnswer(
                        invocation -> {
                            secondWrite.countDown();
                            return WriteResult.SUCCESS;
                        });
        try (ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor()) {
            Future<?> sync = executor.submit(() -> groupSync(consumer));
            await(syncing);
            Future<?> write = executor.submit(() -> consume(consumer, 1, true));
            try {
                assertThat(secondWrite.await(150, TimeUnit.MILLISECONDS)).isFalse();
            } finally {
                release.countDown();
            }
            sync.get(5, TimeUnit.SECONDS);
            write.get(5, TimeUnit.SECONDS);
            assertDurable(consumer, 0);
            groupSync(consumer);
            assertDurable(consumer, 1);
        } finally {
            release.countDown();
            consumer.onShutdown();
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void synchronousAppendWaitsForActualSync(boolean group) throws Exception {
        WAL wal = new WAL(config(group, 1, 60_000));
        WALWriter writer = writer();
        set(wal.getConsumer(), "writer", writer);
        CountDownLatch syncing = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        blockSync(writer, syncing, release);
        try (ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor()) {
            Future<Long> append = executor.submit(() -> wal.append(record(), true));
            try {
                await(syncing);
                assertThrows(TimeoutException.class, () -> append.get(150, TimeUnit.MILLISECONDS));
            } finally {
                release.countDown();
            }
            assertThat(append.get(5, TimeUnit.SECONDS)).isZero();
        } finally {
            release.countDown();
            wal.close();
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void appendFailureWakesWaiterRejectsNewAppendsAndCloseReleasesWriter(boolean group)
            throws Exception {
        WAL wal = new WAL(config(group, 1, 60_000));
        WALWriter writer = writer();
        set(wal.getConsumer(), "writer", writer);
        CountDownLatch closed = new CountDownLatch(1);
        doAnswer(
                        invocation -> {
                            closed.countDown();
                            return null;
                        })
                .when(writer)
                .close();
        doThrow(new IOException("HDFS down")).when(writer).forceSync();
        try (ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor()) {
            Future<?> append =
                    executor.submit(
                            () ->
                                    assertThatThrownBy(() -> wal.append(record(), true))
                                            .isInstanceOf(WALWriteException.class)
                                            .hasMessageContaining("stopped"));
            assertThatCode(() -> append.get(5, TimeUnit.SECONDS)).doesNotThrowAnyException();
            assertThat(wal.isRunning()).isFalse();
            assertThatThrownBy(() -> wal.append(record(), false))
                    .isInstanceOf(WALWriteException.class);
            assertDurable(wal.getConsumer(), -1);
        } finally {
            wal.close();
        }
        await(closed);
        assertDurable(wal.getConsumer(), -1);
    }

    @Test
    void scheduledFailureWakesGroupAppendWaiter() throws Exception {
        WAL wal = new WAL(config(true, 100, 50));
        WALWriter writer = writer();
        set(wal.getConsumer(), "writer", writer);
        doThrow(new IOException("HDFS timer failure")).when(writer).forceSync();
        try (ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor()) {
            Future<?> append =
                    executor.submit(
                            () ->
                                    assertThatThrownBy(() -> wal.appendWithGroupCommit(record()))
                                            .isInstanceOf(WALWriteException.class)
                                            .hasMessageContaining("stopped"));
            try {
                assertThatCode(() -> append.get(5, TimeUnit.SECONDS)).doesNotThrowAnyException();
            } finally {
                append.cancel(true);
            }
            assertDurable(wal.getConsumer(), -1);
        } finally {
            wal.close();
        }
    }

    @Test
    void hsyncFailureNeverFallsBackToHflush() throws Exception {
        HdfsWALWriter writer =
                new HdfsWALWriter(
                        "store", "executor", "hdfs://unused", 1_000_000, 1000, new Configuration());
        FSDataOutputStream stream = mock(FSDataOutputStream.class);
        set(writer, "currentStream", stream);
        doThrow(new IOException("hsync failed")).when(stream).hsync();
        assertThatThrownBy(writer::forceSync)
                .isInstanceOf(IOException.class)
                .hasMessage("hsync failed");
        verify(stream, never()).hflush();
    }

    @ParameterizedTest
    @ValueSource(ints = {0, 1, 2, 3, 4})
    void appendDeadlineIncludesIoLockWait(int mode) throws Exception {
        boolean group = mode >= 2;
        WALConfig config =
                new WALConfig(
                        directory.toString(),
                        "wal",
                        1_000_000,
                        true,
                        16,
                        "NONE",
                        "store",
                        "executor",
                        "",
                        60_000,
                        500,
                        group,
                        mode == 4 ? 100 : 1,
                        500);
        WAL wal = new WAL(config);
        WALWriter writer = writer();
        set(wal.getConsumer(), "writer", writer);
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        if (mode != 4 && mode % 2 == 0) {
            when(writer.write(any()))
                    .thenAnswer(
                            invocation -> {
                                entered.countDown();
                                release.await();
                                return WriteResult.SUCCESS;
                            });
        } else {
            doAnswer(
                            invocation -> {
                                entered.countDown();
                                release.await();
                                return null;
                            })
                    .when(writer)
                    .forceSync();
        }
        try (ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor()) {
            Future<?> append =
                    executor.submit(
                            () ->
                                    assertThatThrownBy(() -> wal.append(record(), true))
                                            .isInstanceOf(WALWriteException.class)
                                            .hasMessageContaining("Timeout"));
            try {
                if (mode == 4) {
                    Field lockField = WALConsumer.class.getDeclaredField("acknowledgementLock");
                    lockField.setAccessible(true);
                    java.util.concurrent.locks.ReentrantLock lock =
                            (java.util.concurrent.locks.ReentrantLock)
                                    lockField.get(wal.getConsumer());
                    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(2);
                    boolean waiting = false;
                    while (!waiting && System.nanoTime() < deadline) {
                        lock.lock();
                        try {
                            Field condition =
                                    WALConsumer.class.getDeclaredField("forceSyncCondition");
                            condition.setAccessible(true);
                            waiting =
                                    lock.hasWaiters(
                                            (java.util.concurrent.locks.Condition)
                                                    condition.get(wal.getConsumer()));
                        } finally {
                            lock.unlock();
                        }
                        if (!waiting) Thread.yield();
                    }
                    assertThat(waiting).isTrue();
                    executor.submit(() -> groupSync(wal.getConsumer()));
                }
                await(entered);
                assertThatCode(() -> append.get(2, TimeUnit.SECONDS)).doesNotThrowAnyException();
                assertThat(release.getCount()).isEqualTo(1);
                assertDurable(wal.getConsumer(), -1);
            } finally {
                release.countDown();
            }
        } finally {
            release.countDown();
            wal.close();
        }
    }

    @Test
    void synchronousAppendDoesNotHoldReadLockWhileWaiting() throws Exception {
        WAL wal = new WAL(config(false, 1, 60_000));
        WALWriter writer = writer();
        set(wal.getConsumer(), "writer", writer);
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        doAnswer(
                        invocation -> {
                            entered.countDown();
                            release.await();
                            return null;
                        })
                .when(writer)
                .forceSync();
        try (ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor()) {
            Future<?> append = executor.submit(() -> wal.append(record(), true));
            try {
                await(entered);
                Field field = WAL.class.getDeclaredField("rwLock");
                field.setAccessible(true);
                java.util.concurrent.locks.ReentrantReadWriteLock lock =
                        (java.util.concurrent.locks.ReentrantReadWriteLock) field.get(wal);
                boolean acquired = lock.writeLock().tryLock(500, TimeUnit.MILLISECONDS);
                try {
                    assertThat(acquired).isTrue();
                } finally {
                    if (acquired) lock.writeLock().unlock();
                }
            } finally {
                release.countDown();
            }
            append.get(5, TimeUnit.SECONDS);
        } finally {
            release.countDown();
            wal.close();
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void repeatedShutdownWaitsForWriterCleanup(boolean walClose) throws Exception {
        WAL wal = walClose ? new WAL(config(false, 1, 60_000)) : null;
        WALWriter writer = writer();
        WALConsumer consumer = walClose ? wal.getConsumer() : consumer(false, 1, writer);
        if (walClose) set(consumer, "writer", writer);
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        CountDownLatch secondStarted = new CountDownLatch(1);
        doAnswer(
                        invocation -> {
                            entered.countDown();
                            release.await();
                            return null;
                        })
                .when(writer)
                .close();
        try (ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor()) {
            Future<?> first = executor.submit(consumer::onShutdown);
            await(entered);
            Future<?> second =
                    executor.submit(
                            () -> {
                                secondStarted.countDown();
                                if (walClose) wal.close();
                                else consumer.onShutdown();
                            });
            try {
                await(secondStarted);
                assertThrows(TimeoutException.class, () -> first.get(100, TimeUnit.MILLISECONDS));
                assertThrows(TimeoutException.class, () -> second.get(100, TimeUnit.MILLISECONDS));
            } finally {
                release.countDown();
            }
            first.get(5, TimeUnit.SECONDS);
            second.get(5, TimeUnit.SECONDS);
            verify(writer).close();
        } finally {
            release.countDown();
            if (wal != null) wal.close();
            else consumer.onShutdown();
        }
    }

    @Test
    void shutdownCanReenterFromWriterCloseWithoutDeadlock() throws Exception {
        WALWriter writer = writer();
        WALConsumer consumer = consumer(false, 1, writer);
        doAnswer(
                        invocation -> {
                            consumer.onShutdown();
                            return null;
                        })
                .when(writer)
                .close();
        try (ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor()) {
            Future<?> shutdown = executor.submit(consumer::onShutdown);
            shutdown.get(2, TimeUnit.SECONDS);
        }
        verify(writer).close();
    }

    @Test
    void recreatedTxnWriterMustReadDurableHistoryNotItsOwnEmptyCache() throws Exception {
        WAL wal = new WAL(config(false, 1, 60_000));
        try {
            var writer = new io.github.rawwise.engine.txn.wal.WalBackedTxnWALWriter(wal);
            writer.writeBegin(
                    new io.github.rawwise.engine.txn.wal.TxnWALRecord.TxnBeginRecord(
                            42,
                            0,
                            io.github.rawwise.engine.txn.IsolationLevel.READ_COMMITTED,
                            java.util.Set.of("table"),
                            1));
            writer.writeWriteIntent(
                    new io.github.rawwise.engine.txn.wal.TxnWALRecord.TxnWriteIntent(
                            42,
                            java.util.Set.of("table"),
                            "table",
                            0,
                            0,
                            io.github.rawwise.engine.txn.IsolationLevel.READ_COMMITTED,
                            0,
                            new byte[] {1},
                            new byte[] {2},
                            io.github.rawwise.engine.txn.wal.TxnWALRecord.WriteType.UPSERT,
                            0,
                            0,
                            0));
            writer.writeCommitted(
                    new io.github.rawwise.engine.txn.wal.TxnWALRecord.TxnCommitted(
                            42, 42, new byte[0]));
        } finally {
            wal.close();
        }
        WAL reopened = new WAL(config(false, 1, 60_000));
        try {
            var recreated = new io.github.rawwise.engine.txn.wal.WalBackedTxnWALWriter(reopened);
            var history = recreated.scan();
            assertThat(history)
                    .anyMatch(
                            r ->
                                    r
                                            instanceof
                                            io.github.rawwise.engine.txn.wal.TxnWALRecord
                                                    .TxnBeginRecord);
            assertThat(history)
                    .anyMatch(
                            r ->
                                    r
                                            instanceof
                                            io.github.rawwise.engine.txn.wal.TxnWALRecord
                                                    .TxnWriteIntent);
            assertThat(history)
                    .anyMatch(
                            r ->
                                    r
                                            instanceof
                                            io.github.rawwise.engine.txn.wal.TxnWALRecord
                                                    .TxnCommitted);
        } finally {
            reopened.close();
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void nodeStartupRequiresOriginalInstalledImageForCommittedTransaction(boolean installed)
            throws Exception {
        var walPath = directory.resolve("wal");
        var walConfig =
                new WALConfig(
                        walPath.toString(),
                        "wal",
                        1_000_000,
                        true,
                        16,
                        "NONE",
                        "store",
                        "executor",
                        "",
                        60_000,
                        120_000,
                        false,
                        1,
                        60_000);
        String tableId = "rawwise.default.review";
        byte[] key = {1};
        byte[] value = {2};
        byte[] markerKey = "__commit_marker__:42".getBytes(StandardCharsets.UTF_8);
        long mapBytes = 4 * 1024 * 1024;

        String instanceId = LmdbInstance.generateInstanceId("_default");
        var original = new LmdbInstance(instanceId, directory.resolve("_default"), mapBytes);
        try {
            if (installed) {
                var put =
                        original.batchPutWithMarker(
                                List.of(key), List.of(value), markerKey, new byte[] {1});
                assertThat(put.writtenCount()).isOne();
            }
        } finally {
            original.close();
        }

        WAL wal = new WAL(walConfig);
        try {
            var writer = new WalBackedTxnWALWriter(wal);
            writer.writeBegin(
                    new TxnWALRecord.TxnBeginRecord(
                            42, 0, IsolationLevel.READ_COMMITTED, Set.of(tableId), 0));
            writer.writeWriteIntent(
                    new TxnWALRecord.TxnWriteIntent(
                            42,
                            Set.of(tableId),
                            tableId,
                            0,
                            0,
                            IsolationLevel.READ_COMMITTED,
                            0,
                            key,
                            value,
                            TxnWALRecord.WriteType.UPSERT,
                            0,
                            0,
                            0));
            writer.writePrepareAndDurable(
                    new TxnWALRecord.TxnPrepareAndDurable(
                            42, new byte[0], List.of(), new byte[0], 1, List.of(key)));
            writer.writeCommitted(new TxnWALRecord.TxnCommitted(42, 42, new byte[0]));
            // A generic sync record cannot retire the typed records or attest to the LMDB image.
            wal.insertSyncMarker(tableId);
        } finally {
            wal.close();
        }

        var storage = mock(StorageManager.class);
        when(storage.localDirectoryExists(directory.toString())).thenReturn(true);
        when(storage.localDirectoryExists(walPath.toString())).thenReturn(true);
        when(storage.hdfsAvailable()).thenReturn(true);
        when(storage.hdfsExists(walPath.toString())).thenReturn(true);
        when(storage.listAllInstanceDirs(directory.toString()))
                .thenReturn(List.of("_default/" + instanceId));
        var reopened = new AtomicReference<LmdbInstance>();
        var tableStore = mock(io.github.rawwise.engine.storage.table.TableStore.class);
        var context =
                RecoveryManager.RecoveryContext.builder()
                        .storageManager(storage)
                        .basePath(directory.toString())
                        .instanceMappedBytes(mapBytes)
                        .hadoopConf(new Configuration())
                        .walConfig(walConfig)
                        .durabilityLevel(DurabilityLevel.NODE)
                        .tableStoreFactory(table -> null)
                        .currentWritableProvider(table -> null)
                        .instanceRegistrar((id, future) -> {})
                        .writableInstanceRegistrar((table, instance) -> reopened.set(instance))
                        .readOnlyInstanceRegistrar((table, instance) -> reopened.set(instance))
                        .build();
        var manager = new RecoveryManager(context);
        try {
            if (installed) {
                manager.loadExistInstance(() -> true, () -> {}, table -> tableStore);
                assertThat(reopened.get().get(key)).containsExactly(value);
            } else {
                assertThatThrownBy(
                                () ->
                                        manager.loadExistInstance(
                                                () -> true, () -> {}, table -> tableStore))
                        .hasRootCauseMessage(
                                "Missing an installed committed transaction at its original target: 42");
                assertThat(reopened.get().get(key)).isNull();
            }
            assertThatThrownBy(() -> manager.discoverRemoteWALTables(walPath.toString()))
                    .hasMessageContaining("Missing an installed committed transaction");
            verify(storage, never()).cleanupWALFiles("wal");
            try (var files = Files.list(walPath)) {
                assertThat(files.anyMatch(path -> path.toString().endsWith(".nwl"))).isTrue();
            }
        } finally {
            if (reopened.get() != null) reopened.get().close();
        }
    }

    private WALConfig config(boolean group, int batch, long interval) {
        return new WALConfig(
                directory.toString(),
                "wal",
                1_000_000,
                true,
                16,
                "NONE",
                "store",
                "executor",
                "",
                60_000,
                120_000,
                group,
                batch,
                interval);
    }

    private WALConsumer consumer(boolean group, int batch, WALWriter writer) throws Exception {
        WALConsumer consumer =
                new WALConsumer(config(group, batch, 60_000), "BINARY", new Configuration());
        set(consumer, "writer", writer);
        set(consumer, "running", true);
        return consumer;
    }

    private static WALWriter writer() throws IOException {
        WALWriter writer = mock(WALWriter.class);
        when(writer.write(any())).thenReturn(WriteResult.SUCCESS);
        return writer;
    }

    private static WALRecord record() {
        return new DefaultWALRecord(-1, new byte[] {1}, 1, 1L, "table", "DATA");
    }

    private static WALEvent event() {
        WALEvent event = new WALEvent();
        event.set(record());
        return event;
    }

    private static void assertDurable(WALConsumer consumer, long sequence) {
        assertThat(consumer.getLastCommittedSequence()).as("committed").isEqualTo(sequence);
        assertThat(consumer.getLastForceSyncedSequence()).as("force synced").isEqualTo(sequence);
        assertThat(consumer.getLastWalPersistedSequence()).as("persisted").isEqualTo(sequence);
    }

    private static void blockSync(WALWriter writer, CountDownLatch syncing, CountDownLatch release)
            throws IOException {
        doAnswer(
                        invocation -> {
                            syncing.countDown();
                            await(release);
                            return null;
                        })
                .when(writer)
                .forceSync();
    }

    private static void await(CountDownLatch latch) throws InterruptedException {
        assertThat(latch.await(5, TimeUnit.SECONDS)).as("latch completed").isTrue();
    }

    private static void set(Object target, String name, Object value) throws Exception {
        Field field = target.getClass().getDeclaredField(name);
        field.setAccessible(true);
        field.set(target, value);
    }

    private static void consume(WALConsumer consumer, long sequence, boolean endOfBatch) {
        try {
            consumer.onEvent(event(), sequence, endOfBatch);
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }

    private static void groupSync(WALConsumer consumer) {
        try {
            Method method = WALConsumer.class.getDeclaredMethod("doGroupForceSync");
            method.setAccessible(true);
            method.invoke(consumer);
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }
}
