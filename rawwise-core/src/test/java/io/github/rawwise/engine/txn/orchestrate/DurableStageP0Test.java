package io.github.rawwise.engine.txn.orchestrate;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import io.github.rawwise.engine.storage.LmdbInstance;
import io.github.rawwise.engine.txn.IsolationLevel;
import io.github.rawwise.engine.txn.TxnMode;
import io.github.rawwise.engine.txn.state.TxnContext;
import io.github.rawwise.engine.txn.wal.TxnWALRecord;
import io.github.rawwise.engine.txn.wal.TxnWALWriter;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Set;
import java.util.function.Function;
import java.util.stream.Stream;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

class DurableStageP0Test {

    private final DefaultDurableStage stage = new DefaultDurableStage();
    private final TxnContext ctx = new TxnContext(42L, 0L, IsolationLevel.READ_COMMITTED, "t1", 0);
    private final TxnWALWriter walWriter = mock(TxnWALWriter.class);

    static Stream<Arguments> invalidBatchResults() {
        return Stream.of(
                Arguments.of(new LmdbInstance.BatchPutResult(0, LmdbInstance.PutStatus.MAP_FULL)),
                Arguments.of(new LmdbInstance.BatchPutResult(0, LmdbInstance.PutStatus.READ_ONLY)),
                Arguments.of((Object) null),
                Arguments.of(new LmdbInstance.BatchPutResult(1, LmdbInstance.PutStatus.SUCCESS)),
                Arguments.of(new LmdbInstance.BatchPutResult(3, LmdbInstance.PutStatus.SUCCESS)));
    }

    @ParameterizedTest
    @MethodSource("invalidBatchResults")
    void singleTableRejectsInvalidBatchResult(LmdbInstance.BatchPutResult batchResult) {
        LmdbInstance lmdb = mock(LmdbInstance.class);
        when(lmdb.batchPutWithMarker(any(), any(), any(), any())).thenReturn(batchResult);

        assertThatThrownBy(
                        () ->
                                stage.execute(
                                        ctx, twoWrites("t1"), lmdb, TxnMode.DEFERRED, walWriter))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("txnId=42")
                .hasMessageContaining("tableId=t1")
                .hasMessageContaining(
                        "status=" + (batchResult == null ? "null" : batchResult.status()))
                .hasMessageContaining(
                        "count=" + (batchResult == null ? "null" : batchResult.writtenCount()));
    }

    @ParameterizedTest
    @MethodSource("invalidBatchResults")
    void multiTableRejectsInvalidBatchResult(LmdbInstance.BatchPutResult batchResult) {
        LmdbInstance first = mock(LmdbInstance.class);
        LmdbInstance second = mock(LmdbInstance.class);
        when(first.batchPutWithMarker(any(), any(), any(), any()))
                .thenReturn(new LmdbInstance.BatchPutResult(1, LmdbInstance.PutStatus.SUCCESS));
        when(second.batchPutWithMarker(any(), any(), any(), any())).thenReturn(batchResult);
        List<TxnWALRecord.TxnWriteIntent> writes =
                List.of(intent("t1", "a"), intent("t2", "b"), intent("t2", "c"));

        assertThatThrownBy(
                        () ->
                                stage.executeMultiTable(
                                        ctx,
                                        writes,
                                        table -> table.equals("t1") ? first : second,
                                        TxnMode.DEFERRED,
                                        walWriter))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("Cross-table writes require recoverable isolation");
        verifyNoInteractions(first, second, walWriter);
    }

    static Stream<Arguments> unavailableTargets() {
        return Stream.of(
                Arguments.of(false, false), Arguments.of(false, true),
                Arguments.of(true, false), Arguments.of(true, true));
    }

    @ParameterizedTest
    @MethodSource("unavailableTargets")
    void missingOrReadonlyTargetFails(boolean multiTable, boolean readOnly) {
        LmdbInstance first = mock(LmdbInstance.class);
        LmdbInstance target = readOnly ? mock(LmdbInstance.class) : null;
        if (target != null) {
            when(target.readOnly()).thenReturn(true);
        }
        String tableId = multiTable ? "t2" : "t1";
        assertThatThrownBy(
                        () -> {
                            if (multiTable) {
                                stage.executeMultiTable(
                                        ctx,
                                        twoWrites("t2"),
                                        table -> target,
                                        TxnMode.DEFERRED,
                                        walWriter);
                            } else {
                                stage.execute(
                                        ctx, twoWrites("t1"), target, TxnMode.DEFERRED, walWriter);
                            }
                        })
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("txnId=42")
                .hasMessageContaining("tableId=" + tableId)
                .hasMessageContaining("status=" + (readOnly ? "READ_ONLY" : "MISSING"))
                .hasMessageContaining("count=0");
        verify(first, never()).batchPutWithMarker(any(), any(), any(), any());
        if (target != null) {
            verify(target, never()).batchPutWithMarker(any(), any(), any(), any());
        }
        verifyNoInteractions(walWriter);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void emptyWriteSetIsNoOp(boolean nullWrites) {
        LmdbInstance lmdb = mock(LmdbInstance.class);
        @SuppressWarnings("unchecked")
        Function<String, LmdbInstance> resolver = mock(Function.class);
        List<TxnWALRecord.TxnWriteIntent> writes = nullWrites ? null : List.of();

        assertEmpty(stage.execute(ctx, writes, lmdb, TxnMode.DEFERRED, walWriter));
        assertEmpty(stage.executeMultiTable(ctx, writes, resolver, TxnMode.DEFERRED, walWriter));
        verifyNoInteractions(lmdb, resolver, walWriter);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void completeSuccessfulBatchReturnsDurableResult(boolean multiTable) {
        LmdbInstance first = mock(LmdbInstance.class);
        when(first.batchPutWithMarker(any(), any(), any(), any()))
                .thenAnswer(
                        invocation ->
                                new LmdbInstance.BatchPutResult(
                                        ((List<?>) invocation.getArgument(0)).size(),
                                        LmdbInstance.PutStatus.SUCCESS));
        DurableStage.DurableResult result;
        if (multiTable) {
            LmdbInstance second = mock(LmdbInstance.class);
            when(second.batchPutWithMarker(any(), any(), any(), any()))
                    .thenAnswer(
                            invocation ->
                                    new LmdbInstance.BatchPutResult(
                                            ((List<?>) invocation.getArgument(0)).size(),
                                            LmdbInstance.PutStatus.SUCCESS));
            result =
                    stage.executeMultiTable(
                            ctx, twoWrites("t1"), table -> first, TxnMode.DEFERRED, walWriter);
            verifyNoInteractions(second);
        } else {
            result = stage.execute(ctx, twoWrites("t1"), first, TxnMode.DEFERRED, walWriter);
        }
        assertThat(result.persistedKeyCount()).isEqualTo(2);
        assertThat(result.persistedByteCount()).isEqualTo(4);
        assertThat(result.commitMarkerWritten()).isTrue();
        verify(first).batchPutWithMarker(any(), any(), any(), any());
        verify(walWriter).writePrepareAndDurable(any());
    }

    private static void assertEmpty(DurableStage.DurableResult result) {
        assertThat(result.persistedKeyCount()).isZero();
        assertThat(result.persistedByteCount()).isZero();
        assertThat(result.commitMarkerWritten()).isFalse();
    }

    private static List<TxnWALRecord.TxnWriteIntent> twoWrites(String tableId) {
        return List.of(intent(tableId, "a"), intent(tableId, "b"));
    }

    private static TxnWALRecord.TxnWriteIntent intent(String tableId, String key) {
        return new TxnWALRecord.TxnWriteIntent(
                42L,
                Set.of(tableId),
                tableId,
                0,
                0L,
                IsolationLevel.READ_COMMITTED,
                0,
                key.getBytes(StandardCharsets.UTF_8),
                new byte[] {1},
                TxnWALRecord.WriteType.UPSERT,
                0L,
                0,
                0L);
    }
}
