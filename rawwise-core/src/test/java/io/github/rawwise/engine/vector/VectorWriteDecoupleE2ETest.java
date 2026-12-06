package io.github.rawwise.engine.vector;

import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.*;

import com.sun.net.httpserver.HttpServer;
import io.github.rawwise.axiom.pipeline.derivation.AsyncDerivationQueue;
import io.github.rawwise.axiom.pipeline.derivation.AutoDerivationHook;
import io.github.rawwise.axiom.pipeline.derivation.DefaultDerivationEngine;
import io.github.rawwise.engine.storage.DynamicMmapStore;
import io.github.rawwise.engine.storage.InMemoryKnowledgeStore;
import io.github.rawwise.engine.storage.StorageTestHelper;
import io.github.rawwise.engine.storage.codec.DefaultValueCodec;
import io.github.rawwise.engine.storage.codec.NullableValueCodec;
import io.github.rawwise.engine.storage.spi.StorageRegistry;
import io.github.rawwise.engine.storage.table.TableStore;
import io.github.rawwise.engine.storage.writer.WriterFactoryBootstrap;
import io.github.rawwise.governance.config.RawWiseConfig;
import io.github.rawwise.metastore.InMemoryMetastore;
import io.github.rawwise.model.op.KvWriteBuilder;
import io.github.rawwise.model.record.Record;
import io.github.rawwise.model.record.Records;
import io.github.rawwise.model.record.Schema;
import io.github.rawwise.model.record.Types;
import java.net.InetSocketAddress;
import java.net.http.HttpClient;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

@DisplayName(".5-1: Vector write decoupling E2E")
class VectorWriteDecoupleE2ETest {

    @TempDir Path tempDir;

    @Test
    @DisplayName("Scalar write survives a real auto-derivation embedding failure")
    void scalarWriteSucceedsWhenEmbeddingUnavailable() throws Exception {
        StorageRegistry.registerDefaults();
        WriterFactoryBootstrap.registerAll();
        String warehouse = tempDir.resolve("warehouse").toString();
        String previousWarehouse = System.getProperty("rawwise.warehouse.path");
        System.setProperty("rawwise.warehouse.path", warehouse);
        CircuitBreaker cb = new CircuitBreaker(1, 60_000L);
        cb.onFailure();
        AtomicInteger embeddingCalls = new AtomicInteger();
        RawWiseConfig config =
                RawWiseConfig.fromMap(
                        Map.of(
                                "rawwise.catalog.warehouse-path", warehouse,
                                "rawwise.storage.lmdb.initial-map-size-mb", 16L,
                                "rawwise.storage.lmdb.max-map-size-mb", 256L));
        try (HttpClient client = HttpClient.newHttpClient();
                HttpEmbeddingProvider provider =
                        new HttpEmbeddingProvider(
                                client,
                                "http://127.0.0.1:1/embeddings",
                                "test-model",
                                null,
                                128,
                                0,
                                32,
                                cb,
                                1000) {
                            @Override
                            public float[] embed(String text) {
                                embeddingCalls.incrementAndGet();
                                return super.embed(text);
                            }
                        };
                InMemoryVectorIndex index = new InMemoryVectorIndex(provider);
                InMemoryMetastore metastore = new InMemoryMetastore();
                InMemoryKnowledgeStore knowledgeStore = new InMemoryKnowledgeStore()) {
            DynamicMmapStore store =
                    DynamicMmapStore.getInstance(warehouse, "vector-decouple", config);
            try (AsyncDerivationQueue queue = new AsyncDerivationQueue(4, knowledgeStore)) {
                store.start();
                store.setMetastore(metastore);
                String tableId = "default.vector_decouple";
                Schema schema =
                        Schema.builder()
                                .field("id", Types.int32(false))
                                .field("body", Types.string())
                                .primaryKey("id")
                                .build();
                TableStore table =
                        store.tableStore(tableId, List.of("id"), () -> (id, version) -> schema);
                store.setTableAiNative(tableId, true);
                AutoDerivationHook hook =
                        new AutoDerivationHook(
                                new DefaultDerivationEngine(store, metastore, knowledgeStore),
                                index,
                                provider,
                                null,
                                null,
                                store);
                hook.setAsyncDerivationQueue(queue);
                table.registerPostWriteHook(hook);
                String scalarValue =
                        "Scalar content must remain readable when embedding is unavailable.";
                Record record =
                        Records.ofSchema(
                                schema,
                                Map.of("id", 1, "body", scalarValue),
                                Record.Kind.INSERT,
                                new DefaultValueCodec(table.getKeyCodec()),
                                1L,
                                1L,
                                1L);
                byte[] encoded = table.getRecordCodec().encode(record);
                byte[] markerKey =
                        ("deriv_incomplete:"
                                        + tableId
                                        + ":raw:"
                                        + Base64.getEncoder()
                                                .encodeToString(record.key().encoded()))
                                .getBytes(StandardCharsets.UTF_8);
                assertTrue(metastore.get(markerKey).isEmpty());

                assertDoesNotThrow(
                        () ->
                                store.write(
                                        KvWriteBuilder.builder()
                                                .table(new StorageTestHelper.TestTable(tableId))
                                                .key(record.key().encoded())
                                                .value(encoded)
                                                .partitionHint(0),
                                        StorageTestHelper.TEST_OWNER));

                await().atMost(Duration.ofSeconds(10))
                        .untilAsserted(
                                () -> {
                                    assertEquals(1, embeddingCalls.get());
                                    var incomplete = metastore.get(markerKey);
                                    assertTrue(incomplete.isPresent());
                                    byte[] marker = incomplete.orElseThrow();
                                    assertTrue(
                                            new String(marker, StandardCharsets.UTF_8)
                                                    .endsWith(
                                                            ":embed:EmbeddingUnavailableException"));
                                });
                Record readBack =
                        table.getRecordCodec()
                                .decode(
                                        NullableValueCodec.decode(
                                                StorageTestHelper.findKey(
                                                                store, tableId, Map.of("id", 1))
                                                        .rawNullableValue()),
                                        table.getSchemaResolver());
                assertEquals(1, readBack.body().value("id").raw());
                assertEquals(scalarValue, readBack.body().value("body").raw());
                float[] query = new float[128];
                query[0] = 1.0f;
                assertTrue(
                        index.search(tableId, query, 10).isEmpty(),
                        "No fake vector may be indexed");
                assertEquals(CircuitBreaker.State.OPEN, provider.getCircuitBreakerState());
            } finally {
                store.close();
            }
        } finally {
            if (previousWarehouse == null) {
                System.clearProperty("rawwise.warehouse.path");
            } else {
                System.setProperty("rawwise.warehouse.path", previousWarehouse);
            }
        }
    }

    @Test
    @DisplayName("OPEN HTTP embedding provider throws without making an HTTP request")
    void openProviderRejectsWithoutHttpRequest() throws Exception {
        AtomicInteger httpRequests = new AtomicInteger();
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext(
                "/embeddings",
                exchange -> {
                    httpRequests.incrementAndGet();
                    exchange.sendResponseHeaders(503, -1);
                    exchange.close();
                });
        server.start();
        CircuitBreaker cb = new CircuitBreaker(1, 60_000L);
        cb.onFailure();
        try (HttpClient client = HttpClient.newHttpClient();
                HttpEmbeddingProvider provider =
                        new HttpEmbeddingProvider(
                                client,
                                "http://127.0.0.1:" + server.getAddress().getPort() + "/embeddings",
                                "test-model",
                                null,
                                128,
                                0,
                                32,
                                cb,
                                1000)) {
            assertEquals(CircuitBreaker.State.OPEN, provider.getCircuitBreakerState());
            assertThrows(EmbeddingUnavailableException.class, () -> provider.embed("test text"));
            assertEquals(0, httpRequests.get());
        } finally {
            server.stop(0);
        }
    }

    @Test
    @DisplayName("vectorcolumnasync")
    void vectorColumnAsyncBackfill() {
        CircuitBreaker cb = new CircuitBreaker(5, 30_000L);
        HttpEmbeddingProvider httpProvider =
                new HttpEmbeddingProvider(null, null, null, null, 64, 0, 32, cb, 1000);
        try (AsyncEmbeddingProvider asyncProvider =
                new AsyncEmbeddingProvider(httpProvider, 2, 32, 5000)) {
            cb.onFailure();
            cb.onFailure();
            cb.onFailure();
            cb.onFailure();
            cb.onFailure();

            asyncProvider.embedAsync(
                    "ns1",
                    "key1",
                    "text1",
                    (key, embedding) -> {
                        fail("Callback should not be called when circuit breaker is OPEN");
                    });

            assertTrue(asyncProvider.pendingCount() > 0);
        }
    }

    @Test
    @DisplayName("cache in test")
    void embeddingCacheHitRate() {
        VectorMetrics metrics = new VectorMetrics();

        metrics.recordCacheHit();
        metrics.recordCacheHit();
        metrics.recordCacheMiss();

        double hitRate = metrics.getEmbeddingCacheHitRate();
        assertEquals(2.0 / 3.0, hitRate, 0.001);

        assertEquals(0.0, new VectorMetrics().getEmbeddingCacheHitRate(), 0.001);
    }
}
