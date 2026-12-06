package io.github.rawwise.engine.txn.orchestrate;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import io.github.rawwise.backend.wal.WAL;
import io.github.rawwise.backend.wal.WALConsumer;
import io.github.rawwise.backend.wal.WALRecord;
import io.github.rawwise.backend.wal.WALWriteException;
import io.github.rawwise.backend.wal.WalWriteAdapter;
import io.github.rawwise.backend.wal.WalWriteAdapter.FailurePolicy;
import io.github.rawwise.engine.storage.DurabilityLevel;
import io.github.rawwise.engine.storage.DurabilityViolationException;
import io.github.rawwise.engine.storage.DynamicMmapStore;
import io.github.rawwise.engine.storage.codec.NullableValueCodec;
import io.github.rawwise.model.op.KvWriteBuilder;
import io.github.rawwise.model.op.Write;
import io.github.rawwise.model.op.WriteBuilder;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Supplier;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;

class WalGuardP0Test {
    private static final String TABLE = "table-测试";
    private static final byte[] KEY = {1, 2};
    private static final byte[] VALUE = {3, 4};
    private final AtomicInteger supplierCalls = new AtomicInteger();
    private final AtomicLong walFailures = new AtomicLong();
    private final Write.Result success = Write.Result.ok(1);
    private final Supplier<Write.Result> supplier =
            () -> {
                supplierCalls.incrementAndGet();
                return success;
            };

    @ParameterizedTest
    @EnumSource(FailurePolicy.class)
    void requiredWalMissingRejectsBeforeSupplier(FailurePolicy policy) {
        WalWriteAdapter adapter = adapter(null, policy);

        assertRejected(adapter, singleKey());
    }

    static Stream<Arguments> policiesAndAvailability() {
        return Stream.of(FailurePolicy.values())
                .flatMap(policy -> Stream.of(false, true).map(down -> Arguments.of(policy, down)));
    }

    static Stream<Arguments> dataLists() {
        return Stream.of(1, 2)
                .flatMap(
                        count ->
                                Stream.of(FailurePolicy.values())
                                        .flatMap(
                                                policy ->
                                                        Stream.of(false, true)
                                                                .map(
                                                                        down ->
                                                                                Arguments.of(
                                                                                        count,
                                                                                        policy,
                                                                                        down))));
    }

    @ParameterizedTest
    @MethodSource("dataLists")
    void dataListOfOneOrManyRejectsBeforeSupplier(
            int count, FailurePolicy policy, boolean hdfsUnavailable) {
        WAL wal = wal(hdfsUnavailable);
        KvWriteBuilder builder =
                KvWriteBuilder.builder().withData(Collections.nCopies(count, Map.of("id", 1)));

        assertRejected(adapter(wal, policy), builder);
        verifyNoAppend(wal);
    }

    @ParameterizedTest
    @MethodSource("policiesAndAvailability")
    void unknownBuilderRejectsBeforeSupplier(FailurePolicy policy, boolean hdfsUnavailable) {
        WAL wal = wal(hdfsUnavailable);

        assertRejected(adapter(wal, policy), mock(WriteBuilder.class));
        verifyNoAppend(wal);
    }

    @ParameterizedTest
    @MethodSource("policiesAndAvailability")
    void emptyKeylessBuilderRejectsBeforeSupplier(FailurePolicy policy, boolean hdfsUnavailable) {
        WAL wal = wal(hdfsUnavailable);

        assertRejected(adapter(wal, policy), KvWriteBuilder.builder());
        verifyNoAppend(wal);
    }

    @Test
    void processModeAllowsNoWal() {
        WalWriteAdapter adapter = new WalWriteAdapter(null, DurabilityLevel.PROCESS, walFailures);

        assertThat(adapter.executeWithWalGuard(singleKey(), TABLE, supplier)).isSameAs(success);
        assertThat(supplierCalls).hasValue(1);
    }

    static Stream<Arguments> appendFailures() {
        return Stream.of(false, true)
                .flatMap(
                        groupCommit ->
                                Stream.of(
                                                new WALWriteException("consumer stopped"),
                                                new IllegalStateException("append failed"))
                                        .map(error -> Arguments.of(groupCommit, error)));
    }

    @ParameterizedTest
    @MethodSource("appendFailures")
    void appendFailureNeverCallsSupplier(boolean groupCommit, RuntimeException error) {
        WAL wal = mock(WAL.class);
        when(wal.isGroupCommitEnabled()).thenReturn(groupCommit);
        if (groupCommit) {
            when(wal.appendWithGroupCommit(any())).thenThrow(error);
        } else {
            when(wal.append(any(), eq(true))).thenThrow(error);
        }

        assertThatThrownBy(
                        () ->
                                adapter(wal, FailurePolicy.DEGRADE)
                                        .executeWithWalGuard(singleKey(), TABLE, supplier))
                .isInstanceOf(DynamicMmapStore.RecoverableWriteException.class);
        assertThat(supplierCalls).hasValue(0);
        assertThat(walFailures).hasValue(1);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void singleKeyUsesWalBeforeSupplier(boolean groupCommit) {
        WAL wal = mock(WAL.class);
        when(wal.isGroupCommitEnabled()).thenReturn(groupCommit);
        List<String> calls = new ArrayList<>();
        if (groupCommit) {
            when(wal.appendWithGroupCommit(any()))
                    .thenAnswer(
                            invocation -> {
                                calls.add("WAL");
                                return 1L;
                            });
        } else {
            when(wal.append(any(), eq(true)))
                    .thenAnswer(
                            invocation -> {
                                calls.add("WAL");
                                return 1L;
                            });
        }

        Write.Result result =
                adapter(wal, FailurePolicy.REJECT)
                        .executeWithWalGuard(
                                singleKey(),
                                TABLE,
                                () -> {
                                    calls.add("supplier");
                                    return supplier.get();
                                });

        assertThat(result).isSameAs(success);
        assertThat(calls).containsExactly("WAL", "supplier");
        assertThat(supplierCalls).hasValue(1);
        assertThat(walFailures).hasValue(0);
    }

    static Stream<Arguments> encodedValues() {
        byte[] encoded = NullableValueCodec.encode(VALUE);
        return Stream.of(
                Arguments.of(VALUE, false, encoded),
                Arguments.of(encoded, true, encoded),
                Arguments.of(null, false, NullableValueCodec.encode(null)),
                Arguments.of(null, true, NullableValueCodec.encode(null)));
    }

    @ParameterizedTest
    @MethodSource("encodedValues")
    void preEncodedValueAndNullRetainEncoding(byte[] value, boolean preEncoded, byte[] expected) {
        WAL wal = mock(WAL.class);
        KvWriteBuilder builder =
                KvWriteBuilder.builder().key(KEY).value(value).valuePreEncoded(preEncoded);

        assertThat(adapter(wal, FailurePolicy.REJECT).executeWithWalGuard(builder, TABLE, supplier))
                .isSameAs(success);

        ArgumentCaptor<WALRecord> record = ArgumentCaptor.forClass(WALRecord.class);
        verify(wal).append(record.capture(), eq(true));
        assertThat(record.getValue().marker()).isEqualTo("DATA");
        assertThat(record.getValue().uniqTableIdentifier()).isEqualTo(TABLE);
        byte[] table = TABLE.getBytes(StandardCharsets.UTF_8);
        byte[] payload =
                ByteBuffer.allocate(4 + table.length + 4 + KEY.length + 4 + expected.length)
                        .putInt(table.length)
                        .put(table)
                        .putInt(KEY.length)
                        .put(KEY)
                        .putInt(expected.length)
                        .put(expected)
                        .array();
        assertThat(record.getValue().value()).containsExactly(payload);
        assertThat(supplierCalls).hasValue(1);
    }

    @ParameterizedTest
    @EnumSource(FailurePolicy.class)
    void hdfsUnavailableOnlyExplicitDegradeAllowsEncodableWrite(FailurePolicy policy) {
        WAL wal = wal(true);
        WalWriteAdapter adapter = adapter(wal, policy);

        if (policy == FailurePolicy.DEGRADE) {
            assertThat(adapter.executeWithWalGuard(singleKey(), TABLE, supplier)).isSameAs(success);
            assertThat(supplierCalls).hasValue(1);
        } else {
            assertRejected(adapter, singleKey());
        }
        verifyNoAppend(wal);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void rejectedOrThrowingSupplierWritesDurableCorrelatedAbort(boolean throwing) {
        WAL wal = mock(WAL.class);
        if (throwing) {
            assertThatThrownBy(
                            () ->
                                    adapter(wal, FailurePolicy.REJECT)
                                            .executeWithWalGuard(
                                                    singleKey(),
                                                    TABLE,
                                                    () -> {
                                                        throw new IllegalStateException(
                                                                "write failed");
                                                    }))
                    .isInstanceOf(IllegalStateException.class);
        } else {
            adapter(wal, FailurePolicy.REJECT)
                    .executeWithWalGuard(
                            singleKey(),
                            TABLE,
                            () -> Write.Result.error(TABLE, new IllegalStateException("MAP_FULL")));
        }
        ArgumentCaptor<WALRecord> records = ArgumentCaptor.forClass(WALRecord.class);
        verify(wal, org.mockito.Mockito.times(2)).append(records.capture(), eq(true));
        WALRecord data = records.getAllValues().get(0);
        WALRecord abort = records.getAllValues().get(1);
        assertThat(data.commitId()).isPositive();
        assertThat(abort.commitId()).isEqualTo(data.commitId());
        assertThat(abort.marker()).isEqualTo("ABORT");
        assertThat(
                        io.github.rawwise.backend.wal.WALRecordCodec.deserializeEnvelope(
                                        io.github.rawwise.backend.wal.WALRecordCodec
                                                .serializeEnvelope(abort))
                                .marker())
                .isEqualTo("ABORT");
    }

    private WalWriteAdapter adapter(WAL wal, FailurePolicy policy) {
        return new WalWriteAdapter(wal, DurabilityLevel.NODE, walFailures, policy);
    }

    private WAL wal(boolean hdfsUnavailable) {
        WAL wal = mock(WAL.class);
        WALConsumer consumer = mock(WALConsumer.class);
        when(wal.getConsumer()).thenReturn(consumer);
        when(consumer.isHdfsUnavailable()).thenReturn(hdfsUnavailable);
        return wal;
    }

    private KvWriteBuilder singleKey() {
        return KvWriteBuilder.builder().key(KEY).value(VALUE);
    }

    private void assertRejected(WalWriteAdapter adapter, WriteBuilder builder) {
        assertThatThrownBy(() -> adapter.executeWithWalGuard(builder, TABLE, supplier))
                .isInstanceOf(DurabilityViolationException.class);
        assertThat(supplierCalls).hasValue(0);
    }

    private void verifyNoAppend(WAL wal) {
        verify(wal, never()).append(any(), eq(true));
        verify(wal, never()).appendWithGroupCommit(any());
    }
}
