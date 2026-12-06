package io.github.rawwise.engine.write;

import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.*;

import io.github.rawwise.backend.wal.WAL;
import io.github.rawwise.backend.wal.WALConsumer;
import io.github.rawwise.backend.wal.WALWriteException;
import io.github.rawwise.engine.storage.DurabilityViolationException;
import io.github.rawwise.engine.storage.DynamicMmapStore;
import io.github.rawwise.engine.storage.DynamicMmapStoreFactory;
import io.github.rawwise.engine.storage.spi.LocalStorageProvider;
import io.github.rawwise.engine.storage.spi.StorageRegistry;
import io.github.rawwise.governance.config.ConfigFactory;
import io.github.rawwise.governance.config.RawWiseConfig;
import io.github.rawwise.governance.config.RawWiseOptions;
import io.github.rawwise.model.op.KvWriteBuilder;
import io.github.rawwise.model.record.RawWiseTable;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import org.apache.hadoop.conf.Configuration;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.NullSource;
import org.junit.jupiter.params.provider.ValueSource;

class DynamicMmapStoreWalPolicyTest {

    @TempDir Path tempDir;

    @BeforeAll
    static void registerStorageProvider() {
        StorageRegistry.instance().register(new LocalStorageProvider());
    }

    @ParameterizedTest
    @NullSource
    @ValueSource(strings = {"REJECT", "reject"})
    void factoryRejectsUnavailableWalByDefaultOrExplicitPolicy(String policy) throws Exception {
        WALConsumer consumer = mock(WALConsumer.class);
        when(consumer.isHdfsUnavailable()).thenReturn(true);
        try (var wals =
                mockConstruction(
                        WAL.class,
                        (wal, context) -> when(wal.getConsumer()).thenReturn(consumer))) {
            DynamicMmapStore store =
                    DynamicMmapStoreFactory.create(
                            tempDir.toString(),
                            "reject-policy",
                            new Configuration(),
                            config(policy));
            try {
                assertThatThrownBy(() -> store.write(singleKeyWrite()))
                        .isInstanceOf(DurabilityViolationException.class)
                        .hasMessageContaining("failure-policy=REJECT");
                verify(wals.constructed().getFirst(), never()).append(any(), eq(true));
            } finally {
                store.close();
            }
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"DEGRADE", "degrade"})
    void factoryDegradesWhenConfiguredAndWalIsUnavailable(String policy) throws Exception {
        WALConsumer consumer = mock(WALConsumer.class);
        when(consumer.isHdfsUnavailable()).thenReturn(true);
        try (var wals =
                mockConstruction(
                        WAL.class,
                        (wal, context) -> when(wal.getConsumer()).thenReturn(consumer))) {
            DynamicMmapStore store =
                    DynamicMmapStoreFactory.create(
                            tempDir.toString(),
                            "degrade-policy",
                            new Configuration(),
                            config(policy));
            try {
                assertThatCode(() -> store.write(singleKeyWrite())).doesNotThrowAnyException();
                verify(wals.constructed().getFirst(), never()).append(any(), eq(true));
            } finally {
                store.close();
            }
        }
    }

    @Test
    void factoryDegradeStillRejectsWalAppendFailure() throws Exception {
        try (var wals =
                mockConstruction(
                        WAL.class,
                        (wal, context) ->
                                when(wal.append(any(), eq(true)))
                                        .thenThrow(new WALWriteException("consumer stopped")))) {
            DynamicMmapStore store =
                    DynamicMmapStoreFactory.create(
                            tempDir.toString(),
                            "append-failure",
                            new Configuration(),
                            config("DEGRADE"));
            try {
                assertThatThrownBy(() -> store.write(singleKeyWrite()))
                        .isInstanceOf(DynamicMmapStore.RecoverableWriteException.class)
                        .hasMessageContaining("WAL write failed");
                verify(wals.constructed().getFirst()).append(any(), eq(true));
            } finally {
                store.close();
            }
        }
    }

    private RawWiseConfig config(String policy) {
        var builder =
                ConfigFactory.builder()
                        .set(RawWiseOptions.STORAGE_DURABILITY_LEVEL, "NODE")
                        .set(
                                RawWiseOptions.STORAGE_WAL_HDFS_PATH,
                                tempDir.resolve("remote-wal").toUri().toString())
                        .set(RawWiseOptions.STORAGE_LMDB_INITIAL_MAP_SIZE_MB, 16L)
                        .set(RawWiseOptions.STORAGE_WRITABLE_INSTANCES, 1);
        if (policy != null) {
            builder.set(RawWiseOptions.WAL_FAILURE_POLICY, policy);
        }
        return builder.build();
    }

    private KvWriteBuilder singleKeyWrite() {
        RawWiseTable table = mock(RawWiseTable.class);
        when(table.uniqId()).thenReturn("catalog.db.wal_policy");
        return KvWriteBuilder.builder()
                .table(table)
                .key("key".getBytes(StandardCharsets.UTF_8))
                .value("value".getBytes(StandardCharsets.UTF_8));
    }
}
