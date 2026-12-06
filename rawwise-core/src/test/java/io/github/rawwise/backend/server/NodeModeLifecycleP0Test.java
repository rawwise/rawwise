package io.github.rawwise.backend.server;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

import io.github.rawwise.engine.storage.DynamicMmapStore;
import io.github.rawwise.engine.storage.InstancePool;
import io.github.rawwise.engine.storage.LmdbInstance;
import io.github.rawwise.engine.txn.orchestrate.TxnOrchestratorFactory;
import io.github.rawwise.engine.txn.orchestrate.TxnOrchestratorImpl;
import io.github.rawwise.governance.config.RawWiseConfig;
import io.github.rawwise.metastore.InMemoryMetastore;
import java.lang.reflect.InvocationTargetException;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;

class NodeModeLifecycleP0Test {
    @org.junit.jupiter.api.io.TempDir java.nio.file.Path tempDir;
    private org.mockito.MockedStatic<io.github.rawwise.governance.config.WarehousePathResolver>
            paths;

    @org.junit.jupiter.api.BeforeEach
    void configurePath() {
        paths = mockStatic(io.github.rawwise.governance.config.WarehousePathResolver.class);
        paths.when(io.github.rawwise.governance.config.WarehousePathResolver::resolve)
                .thenReturn(tempDir.toString());
    }

    @org.junit.jupiter.api.AfterEach
    void restorePath() {
        paths.close();
    }

    @Test
    void embeddedPlanAMustServeTransactionRpcAndRejectUnroutedTables() throws Exception {
        String previousEngine = System.getProperty("rawwise.txn.engine");
        String previousWarehouse = System.getProperty("rawwise.warehouse.path");
        System.setProperty("rawwise.txn.engine", "plan-a");
        var spark = mock(org.apache.spark.sql.SparkSession.class);
        when(spark.sparkContext()).thenReturn(mock(org.apache.spark.SparkContext.class));
        var builder = mock(org.apache.spark.sql.SparkSession.Builder.class, RETURNS_SELF);
        when(builder.getOrCreate()).thenReturn(spark);
        var store = mock(DynamicMmapStore.class);
        var instance = mock(LmdbInstance.class);
        var pool = mock(InstancePool.class);
        var orchestrator = mock(TxnOrchestratorImpl.class);
        var metastore = new InMemoryMetastore();
        when(store.getMetastore()).thenReturn(metastore);
        when(store.currentLmdbInstance(eq("_default"), any())).thenReturn(instance);
        when(store.instancePool()).thenReturn(pool);
        when(pool.getAllInstances()).thenReturn(List.of());
        when(orchestrator.begin(eq(java.util.Set.of("_default")), any()))
                .thenReturn(
                        new io.github.rawwise.engine.txn.state.TxnContext(
                                42,
                                42,
                                io.github.rawwise.engine.txn.IsolationLevel.READ_COMMITTED,
                                "_default",
                                0));
        try (var sparks = mockStatic(org.apache.spark.sql.SparkSession.class);
                var routing =
                        mockStatic(
                                io.github.rawwise.backend.spark.routing.SparkRoutingBridge.class);
                var stores = mockStatic(DynamicMmapStore.class);
                var factory = mockStatic(TxnOrchestratorFactory.class);
                var registry =
                        mockStatic(io.github.rawwise.backend.shared.BackendSharedRegistry.class);
                var storageClose =
                        mockStatic(
                                io.github.rawwise.engine.storage.DynamicMmapStoreFactory.class)) {
            sparks.when(org.apache.spark.sql.SparkSession::builder).thenReturn(builder);
            routing.when(
                            io.github.rawwise.backend.spark.routing.SparkRoutingBridge
                                    ::requireCoordinator)
                    .thenReturn(mock(io.github.rawwise.backend.routing.RoutingCoordinator.class));
            registry.when(io.github.rawwise.backend.shared.BackendSharedRegistry::getMetastore)
                    .thenReturn(metastore);
            registry.when(
                            io.github.rawwise.backend.shared.BackendSharedRegistry
                                    ::getTxnCoordinatorService)
                    .thenReturn(
                            new io.github.rawwise.backend.executor.service
                                    .TxnCoordinatorGrpcService(
                                    orchestrator,
                                    java.util.Set.of(
                                            "_default",
                                            "default._default",
                                            "rawwise.default._default")));
            stores.when(
                            () ->
                                    DynamicMmapStore.getInstance(
                                            anyString(), eq("spark"), any(RawWiseConfig.class)))
                    .thenReturn(store);
            factory.when(
                            () ->
                                    TxnOrchestratorFactory.create(
                                            any(),
                                            any(),
                                            any(),
                                            anyString(),
                                            anyString(),
                                            anyString(),
                                            any(),
                                            any(),
                                            any()))
                    .thenReturn(orchestrator);
            try (var backend = new EmbeddedBackend(config())) {
                backend.start();
                var channel =
                        io.grpc.inprocess.InProcessChannelBuilder.forName(
                                        backend.executorInProcName())
                                .directExecutor()
                                .build();
                try {
                    var stub =
                            io.github.rawwise.txn.TxnCoordinatorServiceGrpc.newBlockingStub(channel)
                                    .withDeadlineAfter(5, java.util.concurrent.TimeUnit.SECONDS);
                    org.assertj.core.api.Assertions.assertThat(
                                    stub.beginTxn(
                                                    io.github.rawwise.txn.BeginTxnRequest
                                                            .newBuilder()
                                                            .addTableIds("_default")
                                                            .setIsolationLevel("READ_COMMITTED")
                                                            .build())
                                            .getTxnId())
                            .isEqualTo(42);
                    assertThatThrownBy(
                                    () ->
                                            stub.beginTxn(
                                                    io.github.rawwise.txn.BeginTxnRequest
                                                            .newBuilder()
                                                            .addTableIds("other_table")
                                                            .setIsolationLevel("READ_COMMITTED")
                                                            .build()))
                            .isInstanceOfSatisfying(
                                    io.grpc.StatusRuntimeException.class,
                                    e ->
                                            org.assertj.core.api.Assertions.assertThat(
                                                            e.getStatus().getCode())
                                                    .isEqualTo(
                                                            io.grpc.Status.Code
                                                                    .FAILED_PRECONDITION));
                } finally {
                    channel.shutdownNow();
                }
            }
            verify(orchestrator, never()).close();
        } finally {
            if (previousEngine == null) System.clearProperty("rawwise.txn.engine");
            else System.setProperty("rawwise.txn.engine", previousEngine);
            if (previousWarehouse == null) System.clearProperty("rawwise.warehouse.path");
            else System.setProperty("rawwise.warehouse.path", previousWarehouse);
            io.github.rawwise.backend.spark.RawWiseDataSource.ServerTxnCoordinatorHolder
                    .setCoordinator(null);
        }
    }

    @Test
    void sparkExecutorMustPublishTheSameTransactionServiceForEmbeddedRpc() throws Exception {
        var plugin = new io.github.rawwise.backend.spark.routing.RawWiseExecutorRoutingPlugin();
        var context = mock(org.apache.spark.api.plugin.PluginContext.class);
        when(context.conf())
                .thenReturn(
                        new org.apache.spark.SparkConf(false)
                                .set("spark.rawwise.executor.grpc.port", "0")
                                .set("spark.rawwise.txn.engine", "PLAN_A"));
        setField(plugin.getClass(), plugin, "pluginContext", context);
        setField(plugin.getClass(), plugin, "executorId", "driver");
        var store = mock(DynamicMmapStore.class);
        var pool = mock(InstancePool.class);
        when(store.getMetastore()).thenReturn(new InMemoryMetastore());
        when(store.currentLmdbInstance(eq("_default"), any())).thenReturn(mock(LmdbInstance.class));
        when(store.instancePool()).thenReturn(pool);
        when(pool.getAllInstances()).thenReturn(List.of());
        doThrow(new IllegalStateException("No AI providers in transaction test"))
                .when(store)
                .initAxiomEngines(any());
        var orchestrator = mock(TxnOrchestratorImpl.class);
        try (var stores = mockStatic(DynamicMmapStore.class);
                var factory = mockStatic(TxnOrchestratorFactory.class);
                var storageClose =
                        mockStatic(
                                io.github.rawwise.engine.storage.DynamicMmapStoreFactory.class)) {
            stores.when(
                            () ->
                                    DynamicMmapStore.getInstance(
                                            anyString(), eq("spark"), any(RawWiseConfig.class)))
                    .thenReturn(store);
            factory.when(
                            () ->
                                    TxnOrchestratorFactory.create(
                                            any(),
                                            any(),
                                            any(),
                                            anyString(),
                                            anyString(),
                                            anyString(),
                                            any(),
                                            any(),
                                            any()))
                    .thenReturn(orchestrator);
            var start = plugin.getClass().getDeclaredMethod("startGrpcServer", RawWiseConfig.class);
            start.setAccessible(true);
            try {
                start.invoke(plugin, config());
                org.assertj.core.api.Assertions.assertThat(
                                io.github.rawwise.backend.shared.BackendSharedRegistry
                                        .getTxnCoordinatorService())
                        .isNotNull();
                var serverField = plugin.getClass().getDeclaredField("grpcServer");
                serverField.setAccessible(true);
                var server = (io.grpc.Server) serverField.get(plugin);
                var channel =
                        io.grpc.ManagedChannelBuilder.forAddress("127.0.0.1", server.getPort())
                                .usePlaintext()
                                .build();
                try {
                    var stub =
                            io.github.rawwise.txn.TxnCoordinatorServiceGrpc.newBlockingStub(channel)
                                    .withDeadlineAfter(5, java.util.concurrent.TimeUnit.SECONDS);
                    assertThatThrownBy(
                                    () ->
                                            stub.beginTxn(
                                                    io.github.rawwise.txn.BeginTxnRequest
                                                            .newBuilder()
                                                            .addTableIds("not_default")
                                                            .setIsolationLevel("READ_COMMITTED")
                                                            .build()))
                            .isInstanceOfSatisfying(
                                    io.grpc.StatusRuntimeException.class,
                                    e ->
                                            org.assertj.core.api.Assertions.assertThat(
                                                            e.getStatus().getCode())
                                                    .isEqualTo(
                                                            io.grpc.Status.Code
                                                                    .FAILED_PRECONDITION));
                } finally {
                    channel.shutdownNow();
                }
            } finally {
                try {
                    plugin.shutdown();
                    verify(orchestrator).stopCleanup();
                    verify(orchestrator, never()).close();
                    org.assertj.core.api.Assertions.assertThat(
                                    io.github.rawwise.backend.shared.BackendSharedRegistry
                                            .getTxnCoordinatorService())
                            .isNull();
                } finally {
                    io.github.rawwise.backend.shared.BackendSharedRegistry.reset();
                }
            }
        }
    }

    @Test
    void sparkPlanAInitializationFailureMustNotStartGrpc() throws Exception {
        var plugin = new io.github.rawwise.backend.spark.routing.RawWiseExecutorRoutingPlugin();
        var context = mock(org.apache.spark.api.plugin.PluginContext.class);
        when(context.conf())
                .thenReturn(
                        new org.apache.spark.SparkConf(false)
                                .set("spark.rawwise.executor.grpc.port", "0")
                                .set("spark.rawwise.txn.engine", "PLAN_A"));
        setField(plugin.getClass(), plugin, "pluginContext", context);
        setField(plugin.getClass(), plugin, "executorId", "driver");
        var store = mock(DynamicMmapStore.class);
        doThrow(new IllegalStateException("metastore unavailable")).when(store).start();
        try (var stores = mockStatic(DynamicMmapStore.class);
                var storageClose =
                        mockStatic(
                                io.github.rawwise.engine.storage.DynamicMmapStoreFactory.class)) {
            stores.when(
                            () ->
                                    DynamicMmapStore.getInstance(
                                            anyString(), eq("spark"), any(RawWiseConfig.class)))
                    .thenReturn(store);
            var start = plugin.getClass().getDeclaredMethod("startGrpcServer", RawWiseConfig.class);
            start.setAccessible(true);
            try {
                assertThatThrownBy(() -> start.invoke(plugin, config()))
                        .isInstanceOf(InvocationTargetException.class)
                        .hasCauseInstanceOf(IllegalStateException.class);
            } finally {
                plugin.shutdown();
            }
        }
    }

    @Test
    void constructorsMustReleaseAcquiredResourcesWhenRecoveryOrSharedServiceFails() {
        String previousEngine = System.getProperty("rawwise.txn.engine");
        String previousWarehouse = System.getProperty("rawwise.warehouse.path");
        System.setProperty("rawwise.txn.engine", "plan-a");
        try {
            for (boolean embedded : new boolean[] {false, true}) {
                var spark = mock(org.apache.spark.sql.SparkSession.class);
                when(spark.sparkContext()).thenReturn(mock(org.apache.spark.SparkContext.class));
                var builder = mock(org.apache.spark.sql.SparkSession.Builder.class, RETURNS_SELF);
                when(builder.getOrCreate()).thenReturn(spark);
                try (var sparks = mockStatic(org.apache.spark.sql.SparkSession.class);
                        var routing =
                                mockStatic(
                                        io.github.rawwise.backend.spark.routing.SparkRoutingBridge
                                                .class);
                        var registry =
                                mockStatic(
                                        io.github.rawwise.backend.shared.BackendSharedRegistry
                                                .class);
                        var stores =
                                mockStatic(
                                        io.github.rawwise.engine.storage.DynamicMmapStoreFactory
                                                .class);
                        var jobs =
                                mockConstruction(
                                        io.github.rawwise.backend.server.job.SparkJobScheduler
                                                .class);
                        var axioms =
                                mockConstruction(
                                        io.github.rawwise.backend.server.service.AxiomServiceImpl
                                                .class,
                                        (axiom, context) ->
                                                when(axiom.bindService())
                                                        .thenReturn(
                                                                io.grpc.ServerServiceDefinition
                                                                        .builder("test.Axiom")
                                                                        .build()));
                        var coordinators =
                                mockConstruction(
                                        io.github.rawwise.backend.server.txn
                                                .DefaultServerTxnCoordinator.class,
                                        (coordinator, context) -> {
                                            if (!embedded) {
                                                doThrow(
                                                                new IllegalStateException(
                                                                        "injected recovery failure"))
                                                        .when(coordinator)
                                                        .recoverOnStartup();
                                            }
                                        })) {
                    sparks.when(org.apache.spark.sql.SparkSession::builder).thenReturn(builder);
                    routing.when(
                                    io.github.rawwise.backend.spark.routing.SparkRoutingBridge
                                            ::requireCoordinator)
                            .thenReturn(
                                    mock(
                                            io.github.rawwise.backend.routing.RoutingCoordinator
                                                    .class));
                    assertThatThrownBy(
                                    () -> {
                                        if (embedded) new EmbeddedBackend(config());
                                        else new Main(0, config());
                                    })
                            .isInstanceOf(IllegalStateException.class);
                    verify(spark).stop();
                    verify(jobs.constructed().get(0)).shutdown();
                    verify(axioms.constructed().get(0)).close();
                    org.assertj.core.api.Assertions.assertThat(
                                    io.github.rawwise.backend.spark.RawWiseDataSource
                                            .ServerTxnCoordinatorHolder.getCoordinator())
                            .isNull();
                    stores.verifyNoInteractions();
                } finally {
                    io.github.rawwise.backend.spark.RawWiseDataSource.ServerTxnCoordinatorHolder
                            .setCoordinator(null);
                }
            }
        } finally {
            if (previousEngine == null) System.clearProperty("rawwise.txn.engine");
            else System.setProperty("rawwise.txn.engine", previousEngine);
            if (previousWarehouse == null) System.clearProperty("rawwise.warehouse.path");
            else System.setProperty("rawwise.warehouse.path", previousWarehouse);
        }
    }

    @Test
    void planAPluginInitFailureMustCleanUpAndIgnoreFailOpen() throws Exception {
        var plugin = new io.github.rawwise.backend.spark.routing.RawWiseExecutorRoutingPlugin();
        var context = mock(org.apache.spark.api.plugin.PluginContext.class);
        var conf = new org.apache.spark.SparkConf(false);
        conf.set("spark.rawwise.routing.register.failOpen", "true");
        conf.set("spark.rawwise.txn.engine", "plan-a");
        conf.set("spark.rawwise.routing.register.maxRetries", "1");
        when(context.conf()).thenReturn(conf);
        when(context.executorID()).thenReturn("1");
        when(context.hostname()).thenReturn("localhost");
        var env = mock(org.apache.spark.SparkEnv.class);
        var rpc = mock(org.apache.spark.rpc.RpcEnv.class);
        when(env.rpcEnv()).thenReturn(rpc);
        when(rpc.address()).thenReturn(new org.apache.spark.rpc.RpcAddress("localhost", 12345));
        var store = mock(DynamicMmapStore.class);
        when(store.getMetastore()).thenThrow(new IllegalStateException("injected init failure"));
        String previous = System.getProperty("rawwise.txn.engine");
        System.setProperty("rawwise.txn.engine", "plan-a");
        try (var envs = mockStatic(org.apache.spark.SparkEnv.class);
                var configs = mockStatic(io.github.rawwise.governance.config.ConfigLoader.class);
                var stores = mockStatic(DynamicMmapStore.class);
                var storageClose =
                        mockStatic(io.github.rawwise.engine.storage.DynamicMmapStoreFactory.class);
                var rpcUtils = mockStatic(org.apache.spark.util.RpcUtils.class);
                var services =
                        mockConstruction(
                                io.github.rawwise.backend.executor.service
                                        .ExecutorPointQueryServiceImpl.class);
                var registry =
                        mockStatic(io.github.rawwise.backend.shared.BackendSharedRegistry.class)) {
            envs.when(org.apache.spark.SparkEnv::get).thenReturn(env);
            configs.when(() -> io.github.rawwise.governance.config.ConfigLoader.load(conf))
                    .thenReturn(config());
            stores.when(
                            () ->
                                    DynamicMmapStore.getInstance(
                                            anyString(), anyString(), any(RawWiseConfig.class)))
                    .thenReturn(store);
            rpcUtils.when(
                            () ->
                                    org.apache.spark.util.RpcUtils.makeDriverRef(
                                            anyString(), same(conf), same(rpc)))
                    .thenReturn(mock(org.apache.spark.rpc.RpcEndpointRef.class));
            assertThatThrownBy(() -> plugin.init(context, java.util.Map.of()))
                    .isInstanceOf(IllegalStateException.class)
                    .hasRootCauseMessage("injected init failure");
            org.assertj.core.api.Assertions.assertThat(services.constructed()).hasSize(1);
            verify(store, never()).close();
            storageClose.verifyNoInteractions();
        } finally {
            if (previous == null) System.clearProperty("rawwise.txn.engine");
            else System.setProperty("rawwise.txn.engine", previous);
        }
    }

    @Test
    void pluginCleanupFailureMustUnpublishServiceButPreserveSharedStores() throws Exception {
        var plugin = new io.github.rawwise.backend.spark.routing.RawWiseExecutorRoutingPlugin();
        var service =
                mock(io.github.rawwise.backend.executor.service.TxnCoordinatorGrpcService.class);
        var orchestrator = mock(TxnOrchestratorImpl.class);
        doThrow(new IllegalStateException("cleanup still running"))
                .when(orchestrator)
                .stopCleanup();
        setField(plugin.getClass(), plugin, "txnOrchestrator", orchestrator);
        setField(plugin.getClass(), plugin, "publishedTxnService", service);
        io.github.rawwise.backend.shared.BackendSharedRegistry.setTxnCoordinatorService(service);
        try (var stores =
                mockStatic(io.github.rawwise.engine.storage.DynamicMmapStoreFactory.class)) {
            assertThatThrownBy(plugin::shutdown).isInstanceOf(IllegalStateException.class);
            org.assertj.core.api.Assertions.assertThat(
                            io.github.rawwise.backend.shared.BackendSharedRegistry
                                    .getTxnCoordinatorService())
                    .isNull();
            stores.verifyNoInteractions();
        } finally {
            io.github.rawwise.backend.shared.BackendSharedRegistry.reset();
        }
    }

    @Test
    void pluginShutdownMustNotCloseProcessSharedStores() {
        var plugin = new io.github.rawwise.backend.spark.routing.RawWiseExecutorRoutingPlugin();
        try (var stores =
                mockStatic(io.github.rawwise.engine.storage.DynamicMmapStoreFactory.class)) {
            plugin.shutdown();
            stores.verifyNoInteractions();
        }
    }

    @Test
    void registryRemovalMustNotEraseReplacementService() throws Exception {
        var serviceType =
                io.github.rawwise.backend.executor.service.TxnCoordinatorGrpcService.class;
        var oldService = mock(serviceType);
        var replacement = mock(serviceType);
        try {
            io.github.rawwise.backend.shared.BackendSharedRegistry.setTxnCoordinatorService(
                    replacement);
            org.assertj.core.api.Assertions.assertThat(
                            io.github.rawwise.backend.shared.BackendSharedRegistry
                                    .clearTxnCoordinatorService(oldService))
                    .isFalse();
            org.assertj.core.api.Assertions.assertThat(
                            io.github.rawwise.backend.shared.BackendSharedRegistry
                                    .getTxnCoordinatorService())
                    .isSameAs(replacement);
            org.assertj.core.api.Assertions.assertThat(
                            io.github.rawwise.backend.shared.BackendSharedRegistry
                                    .clearTxnCoordinatorService(replacement))
                    .isTrue();
        } finally {
            io.github.rawwise.backend.shared.BackendSharedRegistry.setTxnCoordinatorService(null);
        }
    }

    @Test
    void mainStartFailureMustReleaseResourcesBeforeRethrowing() throws Exception {
        var backend = mock(Main.class, CALLS_REAL_METHODS);
        var server = mock(io.grpc.Server.class);
        var client = mock(io.github.rawwise.metastore.GrpcMetastoreClient.class);
        when(server.start()).thenThrow(new java.io.IOException("bind failed"));
        when(server.awaitTermination(anyLong(), any())).thenReturn(true);
        setField(Main.class, backend, "shutdownLatch", new java.util.concurrent.CountDownLatch(1));
        setField(Main.class, backend, "executorChannels", List.of());
        setField(Main.class, backend, "managedMetastoreClients", List.of(client));
        setField(Main.class, backend, "grpcServer", server);
        try (var stores =
                mockStatic(io.github.rawwise.engine.storage.DynamicMmapStoreFactory.class)) {
            assertThatThrownBy(backend::start).isInstanceOf(java.io.IOException.class);
        }
        verify(client).close();
        verify(server).shutdown();
    }

    @Test
    void embeddedStartFailureMustReleaseResourcesBeforeRethrowing() throws Exception {
        var backend = mock(EmbeddedBackend.class, CALLS_REAL_METHODS);
        var server = mock(io.grpc.Server.class);
        var executorServer = mock(io.grpc.Server.class);
        var axiom = mock(io.github.rawwise.backend.server.service.AxiomServiceImpl.class);
        when(server.start()).thenReturn(server);
        when(executorServer.start()).thenThrow(new java.io.IOException("executor bind failed"));
        when(server.awaitTermination(anyLong(), any())).thenReturn(true);
        when(executorServer.awaitTermination(anyLong(), any())).thenReturn(true);
        setField(EmbeddedBackend.class, backend, "grpcServer", server);
        setField(EmbeddedBackend.class, backend, "executorServer", executorServer);
        setField(EmbeddedBackend.class, backend, "axiomService", axiom);
        setField(EmbeddedBackend.class, backend, "managedChannels", List.of());
        try (var stores =
                mockStatic(io.github.rawwise.engine.storage.DynamicMmapStoreFactory.class)) {
            assertThatThrownBy(backend::start).isInstanceOf(java.io.IOException.class);
        }
        verify(axiom).close();
        verify(server).shutdown();
    }

    @Test
    void mainMustManageGrpcAuthMetastoreClientForShutdown() throws Exception {
        var backend = mock(Main.class, CALLS_REAL_METHODS);
        var managed = new java.util.ArrayList<io.github.rawwise.metastore.GrpcMetastoreClient>();
        setField(Main.class, backend, "managedMetastoreClients", managed);
        var method = Main.class.getDeclaredMethod("createAuthMetastore", RawWiseConfig.class);
        method.setAccessible(true);
        var auth =
                method.invoke(
                        backend,
                        RawWiseConfig.fromMap(
                                java.util.Map.of(
                                        "rawwise.metastore.type", "grpc",
                                        "rawwise.metastore.grpc-host", "127.0.0.1",
                                        "rawwise.metastore.grpc-port", "1")));
        org.assertj.core.api.Assertions.assertThat(auth).isNotNull();
        org.assertj.core.api.Assertions.assertThat(managed).hasSize(1);
        managed.get(0).close();
    }

    private RawWiseConfig config() {
        return RawWiseConfig.fromMap(
                java.util.Map.of("rawwise.warehouse.path", tempDir.toString()));
    }

    @Test
    void transactionInitializationFailureMustPreventServing() throws Exception {
        var node = new NodeModeLauncher(config());
        var store = mock(DynamicMmapStore.class);
        var field = NodeModeLauncher.class.getDeclaredField("store");
        field.setAccessible(true);
        field.set(node, store);
        var start = NodeModeLauncher.class.getDeclaredMethod("startGrpcServer");
        start.setAccessible(true);
        try {
            assertThatThrownBy(() -> start.invoke(node))
                    .isInstanceOf(InvocationTargetException.class)
                    .hasCauseInstanceOf(IllegalStateException.class);
        } finally {
            shutdown(node);
        }
    }

    @Test
    void shutdownMustStopTransactionSchedulerBeforeClosingOwnedStore() throws Exception {
        var node = new NodeModeLauncher(config());
        var store = mock(DynamicMmapStore.class);
        var instance = mock(LmdbInstance.class);
        var pool = mock(InstancePool.class);
        var orchestrator = mock(TxnOrchestratorImpl.class);
        when(store.getMetastore()).thenReturn(new InMemoryMetastore());
        when(store.currentLmdbInstance(eq("_default"), any())).thenReturn(instance);
        when(store.instancePool()).thenReturn(pool);
        when(pool.getAllInstances()).thenReturn(List.of());
        var field = NodeModeLauncher.class.getDeclaredField("store");
        field.setAccessible(true);
        field.set(node, store);
        try (var factory = mockStatic(TxnOrchestratorFactory.class)) {
            factory.when(
                            () ->
                                    TxnOrchestratorFactory.create(
                                            any(),
                                            any(),
                                            any(),
                                            anyString(),
                                            anyString(),
                                            anyString(),
                                            any(),
                                            any(),
                                            any()))
                    .thenReturn(orchestrator);
            var start = NodeModeLauncher.class.getDeclaredMethod("startGrpcServer");
            start.setAccessible(true);
            try {
                start.invoke(node);
            } finally {
                shutdown(node);
            }
        }
        var order = inOrder(orchestrator, store);
        var stop = TxnOrchestratorImpl.class.getMethod("stopCleanup");
        stop.invoke(order.verify(orchestrator));
        verify(orchestrator, never()).close();
        order.verify(store).close();
        shutdown(node);
        stop.invoke(verify(orchestrator, times(1)));
        verify(store, times(1)).close();
    }

    @Test
    void shutdownMustForceStopTimedOutGrpcBeforeClosingStore() throws Exception {
        var node = new NodeModeLauncher(config());
        var server = mock(io.grpc.Server.class);
        var store = mock(DynamicMmapStore.class);
        when(server.awaitTermination(anyLong(), any())).thenReturn(false, true);
        for (var entry : java.util.Map.of("grpcServer", server, "store", store).entrySet()) {
            var field = NodeModeLauncher.class.getDeclaredField(entry.getKey());
            field.setAccessible(true);
            field.set(node, entry.getValue());
        }
        shutdown(node);
        var order = inOrder(server, store);
        order.verify(server).shutdown();
        order.verify(server).awaitTermination(anyLong(), any());
        order.verify(server).shutdownNow();
        order.verify(server).awaitTermination(5, TimeUnit.SECONDS);
        verify(server, never()).awaitTermination();
        order.verify(store).close();
    }

    @Test
    void shutdownMustReleaseLatchAndPreserveStoreWhenForcedGrpcDrainTimesOut() throws Exception {
        var node = new NodeModeLauncher(config());
        var server = mock(io.grpc.Server.class);
        var store = mock(DynamicMmapStore.class);
        var latch = new CountDownLatch(1);
        when(server.awaitTermination(5, TimeUnit.SECONDS)).thenReturn(false);
        setField(NodeModeLauncher.class, node, "grpcServer", server);
        setField(NodeModeLauncher.class, node, "store", store);
        setField(NodeModeLauncher.class, node, "shutdownLatch", latch);

        shutdown(node);

        var order = inOrder(server);
        order.verify(server).shutdown();
        order.verify(server).awaitTermination(5, TimeUnit.SECONDS);
        order.verify(server).shutdownNow();
        order.verify(server).awaitTermination(5, TimeUnit.SECONDS);
        verify(server, never()).awaitTermination();
        verifyNoInteractions(store);
        assertThat(latch.getCount()).isZero();
    }

    @Test
    void cleanupMustConfirmTerminationAfterForcedStop() throws Exception {
        var scheduler = mock(java.util.concurrent.ScheduledExecutorService.class);
        when(scheduler.awaitTermination(anyLong(), any())).thenReturn(false, true);
        var orchestrator = cleanupOwner(scheduler);
        orchestrator.stopCleanup();
        var order = inOrder(scheduler);
        order.verify(scheduler).shutdown();
        order.verify(scheduler).awaitTermination(anyLong(), any());
        order.verify(scheduler).shutdownNow();
        order.verify(scheduler).awaitTermination(anyLong(), any());
    }

    @Test
    void unconfirmedCleanupMustNotCloseLmdb() throws Exception {
        var scheduler = mock(java.util.concurrent.ScheduledExecutorService.class);
        var orchestrator = cleanupOwner(scheduler);
        var instance = mock(LmdbInstance.class);
        var field = TxnOrchestratorImpl.class.getDeclaredField("lmdbInstance");
        field.setAccessible(true);
        field.set(orchestrator, instance);
        assertThatThrownBy(orchestrator::close).isInstanceOf(IllegalStateException.class);
        verify(instance, never()).close();
    }

    @Test
    void interruptedCleanupMustFailAndPreserveInterrupt() throws Exception {
        var scheduler = mock(java.util.concurrent.ScheduledExecutorService.class);
        when(scheduler.awaitTermination(anyLong(), any())).thenThrow(new InterruptedException());
        var orchestrator = cleanupOwner(scheduler);
        try {
            assertThatThrownBy(orchestrator::stopCleanup).isInstanceOf(IllegalStateException.class);
            org.assertj.core.api.Assertions.assertThat(Thread.currentThread().isInterrupted())
                    .isTrue();
            verify(scheduler).shutdownNow();
        } finally {
            Thread.interrupted();
        }
    }

    @Test
    void cleanupFailureMustPreserveNodeStorage() throws Exception {
        var node = new NodeModeLauncher(config());
        var store = mock(DynamicMmapStore.class);
        var orchestrator = mock(TxnOrchestratorImpl.class);
        doThrow(new IllegalStateException("cleanup still running"))
                .when(orchestrator)
                .stopCleanup();
        for (var entry :
                java.util.Map.of("txnOrchestrator", orchestrator, "store", store).entrySet()) {
            var field = NodeModeLauncher.class.getDeclaredField(entry.getKey());
            field.setAccessible(true);
            field.set(node, entry.getValue());
        }
        shutdown(node);
        verify(store, never()).close();
        verify(store, never()).setTxnStoreBridge(any());
    }

    @Test
    void mainMustDrainRequestsBeforeClosingMetastoreAndAxiom() throws Exception {
        var backend = mock(Main.class, CALLS_REAL_METHODS);
        var server = mock(io.grpc.Server.class);
        var client = mock(io.github.rawwise.metastore.GrpcMetastoreClient.class);
        var axiom = mock(io.github.rawwise.backend.server.service.AxiomServiceImpl.class);
        when(server.awaitTermination(anyLong(), any())).thenReturn(false, true);
        setField(Main.class, backend, "shutdownLatch", new java.util.concurrent.CountDownLatch(1));
        setField(Main.class, backend, "executorChannels", List.of());
        setField(Main.class, backend, "managedMetastoreClients", List.of(client));
        setField(Main.class, backend, "grpcServer", server);
        setField(Main.class, backend, "axiomService", axiom);
        try (var stores =
                mockStatic(io.github.rawwise.engine.storage.DynamicMmapStoreFactory.class)) {
            backend.shutdown();
        }
        var order = inOrder(server, client, axiom);
        order.verify(server).shutdown();
        order.verify(server).awaitTermination(anyLong(), any());
        order.verify(server).shutdownNow();
        order.verify(server).awaitTermination(anyLong(), any());
        order.verify(axiom).close();
        order.verify(client).close();
    }

    @Test
    void mainMustPreserveDependenciesWhenGrpcTerminationIsUnconfirmed() throws Exception {
        var backend = mock(Main.class, CALLS_REAL_METHODS);
        var server = mock(io.grpc.Server.class);
        var client = mock(io.github.rawwise.metastore.GrpcMetastoreClient.class);
        setField(Main.class, backend, "shutdownLatch", new java.util.concurrent.CountDownLatch(1));
        setField(Main.class, backend, "executorChannels", List.of());
        setField(Main.class, backend, "managedMetastoreClients", List.of(client));
        setField(Main.class, backend, "grpcServer", server);
        try (var stores =
                mockStatic(io.github.rawwise.engine.storage.DynamicMmapStoreFactory.class)) {
            backend.shutdown();
            stores.verifyNoInteractions();
        }
        verify(client, never()).close();
    }

    @Test
    void embeddedMustDrainBothServersBeforeClosingAxiomAndStorage() throws Exception {
        var backend = mock(EmbeddedBackend.class, CALLS_REAL_METHODS);
        var server = mock(io.grpc.Server.class);
        var executorServer = mock(io.grpc.Server.class);
        var axiom = mock(io.github.rawwise.backend.server.service.AxiomServiceImpl.class);
        when(server.awaitTermination(anyLong(), any())).thenReturn(false, true);
        when(executorServer.awaitTermination(anyLong(), any())).thenReturn(true);
        setField(EmbeddedBackend.class, backend, "grpcServer", server);
        setField(EmbeddedBackend.class, backend, "executorServer", executorServer);
        setField(EmbeddedBackend.class, backend, "axiomService", axiom);
        setField(EmbeddedBackend.class, backend, "managedChannels", List.of());
        try (var stores =
                mockStatic(io.github.rawwise.engine.storage.DynamicMmapStoreFactory.class)) {
            backend.close();
            stores.verify(io.github.rawwise.engine.storage.DynamicMmapStoreFactory::closeAll);
        }
        var order = inOrder(server, executorServer, axiom);
        order.verify(server).shutdown();
        order.verify(server).awaitTermination(anyLong(), any());
        order.verify(server).shutdownNow();
        order.verify(server).awaitTermination(anyLong(), any());
        order.verify(executorServer).shutdown();
        order.verify(executorServer).awaitTermination(anyLong(), any());
        order.verify(axiom).close();
    }

    @Test
    void embeddedMustPreserveStorageWhenExecutorDoesNotTerminate() throws Exception {
        var backend = mock(EmbeddedBackend.class, CALLS_REAL_METHODS);
        var server = mock(io.grpc.Server.class);
        var executorServer = mock(io.grpc.Server.class);
        var axiom = mock(io.github.rawwise.backend.server.service.AxiomServiceImpl.class);
        when(server.awaitTermination(anyLong(), any())).thenReturn(true);
        setField(EmbeddedBackend.class, backend, "grpcServer", server);
        setField(EmbeddedBackend.class, backend, "executorServer", executorServer);
        setField(EmbeddedBackend.class, backend, "axiomService", axiom);
        setField(EmbeddedBackend.class, backend, "managedChannels", List.of());
        try (var stores =
                mockStatic(io.github.rawwise.engine.storage.DynamicMmapStoreFactory.class)) {
            backend.close();
            stores.verifyNoInteractions();
        }
        verify(axiom, never()).close();
    }

    @Test
    void mainMustPreserveInterruptAndDependenciesWhenDrainIsInterrupted() throws Exception {
        var backend = mock(Main.class, CALLS_REAL_METHODS);
        var server = mock(io.grpc.Server.class);
        var client = mock(io.github.rawwise.metastore.GrpcMetastoreClient.class);
        when(server.awaitTermination(anyLong(), any())).thenThrow(new InterruptedException());
        setField(Main.class, backend, "shutdownLatch", new java.util.concurrent.CountDownLatch(1));
        setField(Main.class, backend, "executorChannels", List.of());
        setField(Main.class, backend, "managedMetastoreClients", List.of(client));
        setField(Main.class, backend, "grpcServer", server);
        try (var stores =
                mockStatic(io.github.rawwise.engine.storage.DynamicMmapStoreFactory.class)) {
            backend.shutdown();
            org.assertj.core.api.Assertions.assertThat(Thread.currentThread().isInterrupted())
                    .isTrue();
            verify(client, never()).close();
            stores.verifyNoInteractions();
        } finally {
            Thread.interrupted();
        }
    }

    @Test
    void mainMustKeepMetastoreOpenUntilRealInflightRpcCompletes() throws Exception {
        var backend = mock(Main.class, CALLS_REAL_METHODS);
        var client = mock(io.github.rawwise.metastore.GrpcMetastoreClient.class);
        var entered = new java.util.concurrent.CountDownLatch(1);
        var response =
                new java.util.concurrent.atomic.AtomicReference<
                        io.grpc.stub.StreamObserver<com.google.protobuf.Empty>>();
        var method =
                io.grpc.MethodDescriptor
                        .<com.google.protobuf.Empty, com.google.protobuf.Empty>newBuilder()
                        .setType(io.grpc.MethodDescriptor.MethodType.UNARY)
                        .setFullMethodName("drain.Test/Wait")
                        .setRequestMarshaller(
                                io.grpc.protobuf.ProtoUtils.marshaller(
                                        com.google.protobuf.Empty.getDefaultInstance()))
                        .setResponseMarshaller(
                                io.grpc.protobuf.ProtoUtils.marshaller(
                                        com.google.protobuf.Empty.getDefaultInstance()))
                        .build();
        String name = io.grpc.inprocess.InProcessServerBuilder.generateName();
        var server =
                io.grpc.inprocess.InProcessServerBuilder.forName(name)
                        .directExecutor()
                        .addService(
                                io.grpc.ServerServiceDefinition.builder("drain.Test")
                                        .addMethod(
                                                method,
                                                io.grpc.stub.ServerCalls.asyncUnaryCall(
                                                        (request, observer) -> {
                                                            response.set(observer);
                                                            entered.countDown();
                                                        }))
                                        .build())
                        .build()
                        .start();
        var channel =
                io.grpc.inprocess.InProcessChannelBuilder.forName(name).directExecutor().build();
        var shutdownThread = java.util.concurrent.Executors.newSingleThreadExecutor();
        setField(Main.class, backend, "shutdownLatch", new java.util.concurrent.CountDownLatch(1));
        setField(Main.class, backend, "executorChannels", List.of());
        setField(Main.class, backend, "managedMetastoreClients", List.of(client));
        setField(Main.class, backend, "grpcServer", server);
        try {
            var call =
                    io.grpc.stub.ClientCalls.futureUnaryCall(
                            channel.newCall(method, io.grpc.CallOptions.DEFAULT),
                            com.google.protobuf.Empty.getDefaultInstance());
            org.assertj.core.api.Assertions.assertThat(
                            entered.await(5, java.util.concurrent.TimeUnit.SECONDS))
                    .isTrue();
            var stopped = shutdownThread.submit(backend::shutdown);
            org.awaitility.Awaitility.await()
                    .atMost(java.time.Duration.ofSeconds(5))
                    .until(server::isShutdown);
            verify(client, never()).close();
            response.get().onNext(com.google.protobuf.Empty.getDefaultInstance());
            response.get().onCompleted();
            call.get(5, java.util.concurrent.TimeUnit.SECONDS);
            stopped.get(5, java.util.concurrent.TimeUnit.SECONDS);
            verify(client).close();
        } finally {
            server.shutdownNow();
            channel.shutdownNow();
            shutdownThread.shutdownNow();
        }
    }

    @Test
    void mainMustStopBackgroundJobsBeforeMetastore() throws Exception {
        var backend = mock(Main.class, CALLS_REAL_METHODS);
        var jobs = mock(io.github.rawwise.backend.server.job.JobScheduler.class);
        var client = mock(io.github.rawwise.metastore.GrpcMetastoreClient.class);
        setField(Main.class, backend, "shutdownLatch", new java.util.concurrent.CountDownLatch(1));
        setField(Main.class, backend, "executorChannels", List.of());
        setField(Main.class, backend, "managedMetastoreClients", List.of(client));
        setField(Main.class, backend, "jobScheduler", jobs);
        try (var stores =
                mockStatic(io.github.rawwise.engine.storage.DynamicMmapStoreFactory.class)) {
            backend.shutdown();
        }
        var order = inOrder(jobs, client);
        order.verify(jobs).shutdown();
        order.verify(client).close();
    }

    @Test
    void jobSchedulerMustConfirmForcedTermination() throws Exception {
        var jobs =
                mock(
                        io.github.rawwise.backend.server.job.SparkJobScheduler.class,
                        CALLS_REAL_METHODS);
        var timer = mock(java.util.concurrent.ScheduledExecutorService.class);
        var queries = mock(java.util.concurrent.ExecutorService.class);
        when(timer.awaitTermination(anyLong(), any())).thenReturn(false, true);
        when(queries.awaitTermination(anyLong(), any())).thenReturn(false, true);
        setField(
                io.github.rawwise.backend.server.job.SparkJobScheduler.class,
                jobs,
                "scheduler",
                timer);
        setField(
                io.github.rawwise.backend.server.job.SparkJobScheduler.class,
                jobs,
                "queryExecutor",
                queries);
        jobs.shutdown();
        var order = inOrder(timer, queries);
        order.verify(timer).shutdown();
        order.verify(queries).shutdown();
        order.verify(timer).awaitTermination(anyLong(), any());
        order.verify(timer).shutdownNow();
        order.verify(timer).awaitTermination(anyLong(), any());
        order.verify(queries).awaitTermination(anyLong(), any());
        order.verify(queries).shutdownNow();
        order.verify(queries).awaitTermination(anyLong(), any());
    }

    @Test
    void mainMustPreserveStorageWhenJobsCannotStop() throws Exception {
        var backend = mock(Main.class, CALLS_REAL_METHODS);
        var jobs = mock(io.github.rawwise.backend.server.job.JobScheduler.class);
        var client = mock(io.github.rawwise.metastore.GrpcMetastoreClient.class);
        doThrow(new IllegalStateException("queries still running")).when(jobs).shutdown();
        setField(Main.class, backend, "shutdownLatch", new java.util.concurrent.CountDownLatch(1));
        setField(Main.class, backend, "executorChannels", List.of());
        setField(Main.class, backend, "managedMetastoreClients", List.of(client));
        setField(Main.class, backend, "jobScheduler", jobs);
        try (var stores =
                mockStatic(io.github.rawwise.engine.storage.DynamicMmapStoreFactory.class)) {
            assertThatThrownBy(backend::shutdown).isInstanceOf(IllegalStateException.class);
            verify(client, never()).close();
            stores.verifyNoInteractions();
        }
    }

    @Test
    void jobSchedulerMustRejectUnconfirmedQueryTermination() throws Exception {
        var jobs =
                mock(
                        io.github.rawwise.backend.server.job.SparkJobScheduler.class,
                        CALLS_REAL_METHODS);
        var timer = mock(java.util.concurrent.ScheduledExecutorService.class);
        var queries = mock(java.util.concurrent.ExecutorService.class);
        when(timer.awaitTermination(anyLong(), any())).thenReturn(true);
        setField(
                io.github.rawwise.backend.server.job.SparkJobScheduler.class,
                jobs,
                "scheduler",
                timer);
        setField(
                io.github.rawwise.backend.server.job.SparkJobScheduler.class,
                jobs,
                "queryExecutor",
                queries);
        assertThatThrownBy(jobs::shutdown)
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("Query executor termination unconfirmed");
    }

    private static void setField(Class<?> type, Object target, String name, Object value)
            throws Exception {
        var field = type.getDeclaredField(name);
        field.setAccessible(true);
        field.set(target, value);
    }

    private static TxnOrchestratorImpl cleanupOwner(
            java.util.concurrent.ScheduledExecutorService scheduler) throws Exception {
        var orchestrator = mock(TxnOrchestratorImpl.class, CALLS_REAL_METHODS);
        var field = TxnOrchestratorImpl.class.getDeclaredField("cleanupScheduler");
        field.setAccessible(true);
        field.set(orchestrator, scheduler);
        return orchestrator;
    }

    private static void shutdown(NodeModeLauncher node) throws Exception {
        var shutdown = NodeModeLauncher.class.getDeclaredMethod("shutdown");
        shutdown.setAccessible(true);
        shutdown.invoke(node);
    }
}
