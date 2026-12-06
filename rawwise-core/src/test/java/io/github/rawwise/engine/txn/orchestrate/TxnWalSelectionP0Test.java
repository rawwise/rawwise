package io.github.rawwise.engine.txn.orchestrate;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verifyNoInteractions;

import io.github.rawwise.backend.wal.WAL;
import io.github.rawwise.engine.txn.wal.NoOpTxnWALWriter;
import io.github.rawwise.engine.txn.wal.WalBackedTxnWALWriter;
import io.github.rawwise.governance.config.TxnEngineConfig;
import org.junit.jupiter.api.Test;

@org.junit.jupiter.api.parallel.ResourceLock(
        org.junit.jupiter.api.parallel.Resources.SYSTEM_PROPERTIES)
class TxnWalSelectionP0Test {
    @org.junit.jupiter.api.io.TempDir java.nio.file.Path directory;

    @Test
    void processExecutorSupportsRegularTransactionRpcWithoutWal() throws Exception {
        String key = "rawwise.wal.mode";
        String saved = System.getProperty(key);
        System.clearProperty(key);
        try {
            var cfg = TxnEngineConfig.forExecutorPlanA(false);
            assertThat(cfg.getWalMode()).isEqualTo(TxnEngineConfig.WalMode.NONE);
            assertThat(TxnEngineConfig.forExecutorPlanA(true).getWalMode())
                    .isEqualTo(TxnEngineConfig.WalMode.LMDB_LOCAL);
            var metastore = new io.github.rawwise.metastore.InMemoryMetastore();
            var instance =
                    new io.github.rawwise.engine.storage.LmdbInstance(
                            "process-executor-test", directory, 4 * 1024 * 1024);
            String serverName = io.grpc.inprocess.InProcessServerBuilder.generateName();
            try {
                var orchestrator =
                        TxnOrchestratorFactory.create(
                                cfg, metastore, instance, "rawwise", "default", "_default", null);
                var server =
                        io.grpc.inprocess.InProcessServerBuilder.forName(serverName)
                                .directExecutor()
                                .addService(
                                        new io.github.rawwise.backend.executor.service
                                                .TxnCoordinatorGrpcService(orchestrator))
                                .build()
                                .start();
                var channel =
                        io.grpc.inprocess.InProcessChannelBuilder.forName(serverName)
                                .directExecutor()
                                .build();
                try {
                    var stub =
                            io.github.rawwise.txn.TxnCoordinatorServiceGrpc.newBlockingStub(
                                    channel);
                    var begun =
                            stub.beginTxn(
                                    io.github.rawwise.txn.BeginTxnRequest.newBuilder()
                                            .addTableIds("rawwise.default.review")
                                            .setIsolationLevel("READ_COMMITTED")
                                            .build());
                    var result =
                            stub.commitTxn(
                                    io.github.rawwise.txn.CommitTxnRequest.newBuilder()
                                            .setTxnId(begun.getTxnId())
                                            .build());
                    assertThat(result.getSuccess()).isTrue();
                } finally {
                    channel.shutdownNow();
                    server.shutdownNow();
                    ((TxnOrchestratorImpl) orchestrator).stopCleanup();
                }
            } finally {
                instance.close();
                metastore.close();
            }
            System.setProperty(key, "none");
            assertThatThrownBy(() -> TxnEngineConfig.forExecutorPlanA(true))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("NODE");
        } finally {
            if (saved == null) System.clearProperty(key);
            else System.setProperty(key, saved);
        }
    }

    @Test
    void missingLocalWalFails() {
        TxnEngineConfig config =
                TxnEngineConfig.planAWithWalMode(TxnEngineConfig.WalMode.LMDB_LOCAL);

        assertThatThrownBy(() -> TxnOrchestratorFactory.selectWalWriter(config, null))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("LMDB_LOCAL")
                .hasMessageContaining("requires a WAL")
                .hasMessageContaining("NONE")
                .hasMessageContaining("no WAL recovery");
    }

    @Test
    void hdfsAlwaysFailsWithoutFallback() {
        TxnEngineConfig config = TxnEngineConfig.planAWithWalMode(TxnEngineConfig.WalMode.HDFS);
        WAL wal = mock(WAL.class);

        assertThatThrownBy(() -> TxnOrchestratorFactory.selectWalWriter(config, null))
                .isInstanceOf(UnsupportedOperationException.class)
                .hasMessageContaining("HDFS")
                .hasMessageContaining("not implemented");
        assertThatThrownBy(() -> TxnOrchestratorFactory.selectWalWriter(config, wal))
                .isInstanceOf(UnsupportedOperationException.class)
                .hasMessageContaining("HDFS")
                .hasMessageContaining("not implemented");
        verifyNoInteractions(wal);
    }

    @Test
    void explicitNoneSelectsNoop() {
        TxnEngineConfig config = TxnEngineConfig.planAWithWalMode(TxnEngineConfig.WalMode.NONE);
        WAL wal = mock(WAL.class);

        assertThat(TxnOrchestratorFactory.selectWalWriter(config, null))
                .isSameAs(NoOpTxnWALWriter.INSTANCE);
        assertThat(TxnOrchestratorFactory.selectWalWriter(config, wal))
                .isSameAs(NoOpTxnWALWriter.INSTANCE);
        verifyNoInteractions(wal);
    }

    @Test
    void providedLocalWalSelectsWalBacked() throws Exception {
        TxnEngineConfig config =
                TxnEngineConfig.planAWithWalMode(TxnEngineConfig.WalMode.LMDB_LOCAL);
        WAL wal = mock(WAL.class);

        assertThat(TxnOrchestratorFactory.selectWalWriter(config, wal))
                .isExactlyInstanceOf(WalBackedTxnWALWriter.class);
        org.mockito.Mockito.verify(wal).readDurableRecords();
        org.mockito.Mockito.verifyNoMoreInteractions(wal);
    }
}
