package io.github.rawwise.engine.vector;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

import java.nio.file.Path;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class VectorColdStoreE2ETest {

    @TempDir Path tempDir;

    private float[] vec(float... values) {
        return values;
    }

    @Test
    void inMemoryIndex_searchMergesHotAndCold() {
        EmbeddingProvider provider = text -> vec(1f, 0f, 0f);
        try (InMemoryVectorIndex index = new InMemoryVectorIndex(provider);
                FlatVectorColdStore coldStore =
                        new FlatVectorColdStore(tempDir.resolve("cold"), 3)) {

            index.setColdStore(coldStore);

            index.indexWithEmbedding("ns1", "hot1", vec(1f, 0f, 0f));
            index.indexWithEmbedding("ns1", "hot2", vec(0.9f, 0.1f, 0f));

            coldStore.write(
                    "ns1",
                    "block1",
                    List.of(
                            new ColdVectorEntry("cold1", vec(0f, 1f, 0f), "cold abstract"),
                            new ColdVectorEntry("cold2", vec(0f, 0f, 1f), "cold abstract 2")));

            List<VectorSearchResult> results = index.search("ns1", vec(1f, 0f, 0f), 10);

            assertFalse(results.isEmpty());
            assertTrue(results.stream().anyMatch(r -> r.entryKey().equals("hot1")));
            assertTrue(results.stream().anyMatch(r -> r.entryKey().equals("cold1")));
        }
    }

    @Test
    void flushToCold_movesEntriesFromHotToCold() {
        EmbeddingProvider provider = text -> vec(1f, 0f, 0f);
        try (InMemoryVectorIndex index = new InMemoryVectorIndex(provider);
                FlatVectorColdStore coldStore =
                        new FlatVectorColdStore(tempDir.resolve("cold"), 3)) {

            index.setColdStore(coldStore);

            index.indexWithEmbedding("ns1", "key1", vec(1f, 0f, 0f));
            index.indexWithEmbedding("ns1", "key2", vec(0f, 1f, 0f));

            index.flushToCold("ns1", List.of("key1"));

            List<VectorSearchResult> results = index.search("ns1", vec(1f, 0f, 0f), 10);
            assertTrue(results.stream().anyMatch(r -> r.entryKey().equals("key1")));
            assertTrue(coldStore.hasColdData("ns1"));
        }
    }

    @Test
    void delete_propagatesToColdStore() {
        EmbeddingProvider provider = text -> vec(1f, 0f, 0f);
        try (InMemoryVectorIndex index = new InMemoryVectorIndex(provider);
                FlatVectorColdStore coldStore =
                        new FlatVectorColdStore(tempDir.resolve("cold"), 3)) {

            index.setColdStore(coldStore);

            coldStore.write(
                    "ns1", "block1", List.of(new ColdVectorEntry("cold1", vec(1f, 0f, 0f), "a1")));

            index.delete("ns1", "cold1");

            List<VectorSearchResult> results = coldStore.search("ns1", vec(1f, 0f, 0f), 10);
            assertTrue(results.isEmpty());
        }
    }

    @Test
    void flushToCold_noDataLossOnWriteFailure() {
        EmbeddingProvider provider = text -> vec(1f, 0f, 0f);
        try (InMemoryVectorIndex index = new InMemoryVectorIndex(provider)) {

            index.indexWithEmbedding("ns1", "key1", vec(1f, 0f, 0f));

            assertThrows(
                    IllegalStateException.class, () -> index.flushToCold("ns1", List.of("key1")));

            List<VectorSearchResult> results = index.search("ns1", vec(1f, 0f, 0f), 10);
            assertTrue(results.stream().anyMatch(r -> r.entryKey().equals("key1")));
        }
    }

    @Test
    void jVectorIndex_searchMergesHotAndCold() {
        JVectorConfig config =
                new JVectorConfig(
                        "memory", 3, 16, 10, 50, tempDir.toString(), 10000, 10000, 500000);
        EmbeddingProvider provider = text -> vec(1f, 0f, 0f);
        try (JVectorVectorIndex index = new JVectorVectorIndex(config, provider);
                FlatVectorColdStore coldStore =
                        new FlatVectorColdStore(tempDir.resolve("cold"), 3)) {

            index.setColdStore(coldStore);

            index.indexWithEmbedding("ns1", "hot1", vec(1f, 0f, 0f));
            index.indexWithEmbedding("ns1", "hot2", vec(0.9f, 0.1f, 0f));

            coldStore.write(
                    "ns1",
                    "block1",
                    List.of(
                            new ColdVectorEntry("cold1", vec(0f, 1f, 0f), "cold abstract"),
                            new ColdVectorEntry("cold2", vec(0f, 0f, 1f), "cold abstract 2")));

            List<VectorSearchResult> results = index.search("ns1", vec(1f, 0f, 0f), 10);

            assertFalse(results.isEmpty());
            assertTrue(results.stream().anyMatch(r -> r.entryKey().equals("hot1")));
            assertTrue(results.stream().anyMatch(r -> r.entryKey().equals("cold1")));
        }
    }

    @Test
    void jVectorIndex_searchesColdOnlyNamespace() {
        JVectorConfig config =
                new JVectorConfig(
                        "memory", 3, 16, 10, 50, tempDir.toString(), 10000, 10000, 500000);
        try (JVectorVectorIndex index = new JVectorVectorIndex(config, text -> vec(1f, 0f, 0f));
                FlatVectorColdStore coldStore =
                        new FlatVectorColdStore(tempDir.resolve("cold"), 3)) {
            index.setColdStore(coldStore);
            coldStore.write(
                    "cold-only",
                    "block",
                    List.of(new ColdVectorEntry("key", vec(1f, 0f, 0f), "cold abstract")));

            List<VectorSearchResult> results = index.search("cold-only", vec(1f, 0f, 0f), 5);

            assertEquals(1, results.size());
            assertEquals("key", results.getFirst().entryKey());
            assertEquals("cold abstract", results.getFirst().l0Abstract());
            assertEquals(1f, results.getFirst().score(), 0.0001f);
            assertTrue(index.search("other", vec(1f, 0f, 0f), 5).isEmpty());
        }
    }

    @Test
    void jVectorIndex_hotValueWinsOverStaleColdDuplicate() {
        JVectorConfig config =
                new JVectorConfig(
                        "memory", 3, 16, 10, 50, tempDir.toString(), 10000, 10000, 500000);
        try (JVectorVectorIndex index = new JVectorVectorIndex(config, text -> vec(1f, 0f, 0f));
                FlatVectorColdStore coldStore =
                        new FlatVectorColdStore(tempDir.resolve("cold"), 3)) {
            index.setColdStore(coldStore);
            coldStore.write(
                    "ns",
                    "block",
                    List.of(new ColdVectorEntry("duplicate", vec(1f, 0f, 0f), "stale")));
            index.indexWithEmbedding("ns", "duplicate", vec(-1f, 0f, 0f));
            index.indexWithEmbedding("ns", "winner", vec(0.6f, 0.8f, 0f));

            List<VectorSearchResult> results = index.search("ns", vec(1f, 0f, 0f), 10);

            assertEquals(
                    List.of("winner", "duplicate"),
                    results.stream().map(VectorSearchResult::entryKey).toList());
            assertEquals(-1f, results.get(1).score(), 0.0001f);
            assertNotEquals("stale", results.get(1).l0Abstract());
            assertEquals("winner", index.search("ns", vec(1f, 0f, 0f), 1).getFirst().entryKey());
            coldStore.write(
                    "ns",
                    "second-block",
                    List.of(new ColdVectorEntry("cold-winner", vec(0.8f, 0.6f, 0f), "current")));
            assertEquals(
                    "cold-winner", index.search("ns", vec(1f, 0f, 0f), 1).getFirst().entryKey());
        }
    }

    @Test
    void jVectorIndex_mergedUpdateWinsOverStaleColdDuplicate() {
        JVectorConfig config =
                new JVectorConfig(
                        "memory", 3, 16, 10, 50, tempDir.toString(), 10000, 10000, 500000);
        try (JVectorVectorIndex index = new JVectorVectorIndex(config, text -> vec(1f, 0f, 0f));
                FlatVectorColdStore coldStore =
                        new FlatVectorColdStore(tempDir.resolve("cold"), 3)) {
            index.setColdStore(coldStore);
            index.indexWithEmbedding("ns", "duplicate", vec(1f, 0f, 0f));
            index.flushToCold("ns", List.of("duplicate"));
            index.indexWithEmbedding("ns", "duplicate", vec(-1f, 0f, 0f));
            index.indexWithEmbedding("ns", "winner", vec(0.6f, 0.8f, 0f));
            for (int i = 0; i < 60; i++) {
                index.indexWithEmbedding("ns", "runner-up-" + i, vec(0.5f, 0.8660254f, 0f));
            }
            index.persist();
            coldStore.write(
                    "ns",
                    "new-block",
                    List.of(new ColdVectorEntry("cold-winner", vec(0.8f, 0.6f, 0f), "current")));

            List<VectorSearchResult> results = index.search("ns", vec(1f, 0f, 0f), 1);

            assertEquals(1, results.size());
            assertEquals("cold-winner", results.getFirst().entryKey());
            assertEquals(0.8f, results.getFirst().score(), 0.0001f);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void jVectorIndex_latestColdValueWinsOverOldWarmPosting(boolean useLance) {
        JVectorConfig config =
                new JVectorConfig(
                        "memory", 3, 16, 10, 50, tempDir.toString(), 10000, 10000, 500000);
        try (VectorColdStore coldStore = coldStore(useLance, 100);
                JVectorVectorIndex index =
                        new JVectorVectorIndex(config, text -> vec(1f, 0f, 0f))) {
            index.setColdStore(coldStore);
            index.indexWithEmbedding("ns", "updated", vec(1, 0, 0));
            index.indexWithEmbedding("ns", "winner", vec(0.6f, 0.8f, 0));
            index.persist();
            index.indexWithEmbedding("ns", "updated", vec(-1, 0, 0), "latest");
            index.flushToCold("ns", List.of("updated"));
            index.flushToCold("ns", List.of("updated"));

            assertEquals("winner", index.search("ns", vec(1, 0, 0), 1).getFirst().entryKey());
            assertEquals(
                    List.of(new VectorSearchResult("updated", "latest", 1)),
                    index.search("ns", vec(-1, 0, 0), 1));
        }
        try (VectorColdStore coldStore = coldStore(useLance, 100);
                JVectorVectorIndex reopened =
                        new JVectorVectorIndex(config, text -> vec(1f, 0f, 0f))) {
            reopened.setColdStore(coldStore);
            reopened.flushToCold("ns", List.of("updated"));
            assertEquals(
                    List.of(new VectorSearchResult("updated", "latest", 1)),
                    reopened.search("ns", vec(-1, 0, 0), 1));
        }
    }

    @Test
    void jVectorIndex_hotOwnerShadowsWarmPostingOutsideHotTopK() {
        JVectorConfig config =
                new JVectorConfig(
                        "memory", 3, 16, 10, 50, tempDir.toString(), 10000, 10000, 500000);
        try (JVectorVectorIndex index = new JVectorVectorIndex(config, text -> vec(1f, 0f, 0f))) {
            index.indexWithEmbedding("ns", "updated", vec(1, 0, 0));
            index.indexWithEmbedding("ns", "warm", vec(0, 1, 0));
            index.persist();
            index.indexWithEmbedding("ns", "updated", vec(-1, 0, 0));
            index.indexWithEmbedding("ns", "winner", vec(0.6f, 0.8f, 0));

            assertEquals(
                    List.of(new VectorSearchResult("winner", "", 0.6f)),
                    index.search("ns", vec(1, 0, 0), 1));
        }
    }

    @Test
    void jVectorIndex_passesOnlyRequestedBudgetAndFiltersWarmCopies() {
        JVectorConfig config =
                new JVectorConfig(
                        "memory", 3, 16, 10, 50, tempDir.toString(), 10000, 10000, 500000);
        try (FlatVectorColdStore coldStore =
                        spy(new FlatVectorColdStore(tempDir.resolve("cold"), 3));
                JVectorVectorIndex index =
                        new JVectorVectorIndex(config, text -> vec(1f, 0f, 0f))) {
            index.setColdStore(coldStore);
            index.indexWithEmbedding("ns", "warm", vec(-1, 0, 0));
            index.indexWithEmbedding("ns", "other", vec(0, 1, 0));
            index.persist();
            coldStore.write(
                    "ns",
                    "block",
                    List.of(
                            new ColdVectorEntry("warm", vec(1, 0, 0), "stale"),
                            new ColdVectorEntry("eligible", vec(0.6f, 0.8f, 0), "current")));

            assertEquals("eligible", index.search("ns", vec(1, 0, 0), 1).getFirst().entryKey());
            verify(coldStore).search(eq("ns"), any(float[].class), eq(1), any());
            verify(coldStore, never()).search(anyString(), any(float[].class), anyInt());
        }
    }

    @Test
    void lanceFilteredIvfSearchFillsFromUnprobedClusters() {
        try (LanceVectorColdStore coldStore =
                new LanceVectorColdStore(tempDir.resolve("cold"), 3, 100, true, 1, 1)) {
            coldStore.write(
                    "ns",
                    "block",
                    List.of(
                            new ColdVectorEntry("excluded-1", vec(1, 0, 0), ""),
                            new ColdVectorEntry("excluded-2", vec(1, 0, 0), ""),
                            new ColdVectorEntry("excluded-3", vec(1, 0, 0), ""),
                            new ColdVectorEntry("excluded-4", vec(1, 0, 0), ""),
                            new ColdVectorEntry("excluded-5", vec(1, 0, 0), ""),
                            new ColdVectorEntry("first", vec(-0.6f, 0.8f, 0), ""),
                            new ColdVectorEntry("second", vec(-0.8f, 0.6f, 0), ""),
                            new ColdVectorEntry("third", vec(-1, 0, 0), "")));
            assertTrue(
                    coldStore.search("ns", vec(1, 0, 0), 2).stream()
                            .allMatch(hit -> hit.entryKey().startsWith("excluded-")));

            coldStore.delete("ns", List.of("a", "b", "c", "d", "e", "f", "g", "h"));
            assertEquals(
                    List.of("first", "second"),
                    coldStore
                            .search("ns", vec(1, 0, 0), 2, key -> !key.startsWith("excluded-"))
                            .stream()
                            .map(VectorSearchResult::entryKey)
                            .toList());
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void jVectorIndex_capacityRejectedFlushKeepsCurrentHotValue(boolean useLance) {
        JVectorConfig config =
                new JVectorConfig(
                        "memory", 3, 16, 10, 50, tempDir.toString(), 10000, 10000, 500000);
        try (VectorColdStore coldStore = coldStore(useLance, 1);
                JVectorVectorIndex index =
                        new JVectorVectorIndex(config, text -> vec(1f, 0f, 0f))) {
            index.setColdStore(coldStore);
            coldStore.write("ns", "full", List.of(new ColdVectorEntry("cold", vec(-1, 0, 0), "")));
            index.indexWithEmbedding("ns", "hot", vec(1, 0, 0), "current");

            assertThrows(
                    IllegalStateException.class, () -> index.flushToCold("ns", List.of("hot")));

            assertEquals(
                    List.of(new VectorSearchResult("hot", "current", 1)),
                    index.search("ns", vec(1, 0, 0), 1));
            assertEquals(
                    List.of("cold"),
                    coldStore.search("ns", vec(1, 0, 0), 10).stream()
                            .map(VectorSearchResult::entryKey)
                            .toList());
        }
    }

    @Test
    void jVectorIndex_flatRejectedTombstoneFlushKeepsReinsertedValue() {
        JVectorConfig config =
                new JVectorConfig(
                        "memory", 3, 16, 10, 50, tempDir.toString(), 10000, 10000, 500000);
        try (VectorColdStore coldStore = coldStore(false, 100);
                JVectorVectorIndex index =
                        new JVectorVectorIndex(config, text -> vec(1f, 0f, 0f))) {
            index.setColdStore(coldStore);
            index.indexWithEmbedding("ns", "updated", vec(-1, 0, 0), "old");
            index.flushToCold("ns", List.of("updated"));
            index.delete("ns", "updated");
            index.indexWithEmbedding("ns", "updated", vec(1, 0, 0), "new");

            assertThrows(
                    IllegalStateException.class, () -> index.flushToCold("ns", List.of("updated")));
            assertEquals(
                    List.of(new VectorSearchResult("updated", "new", 1)),
                    index.search("ns", vec(1, 0, 0), 1));
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void jVectorIndex_reopensLatestWarmUpsert(boolean useLmdb) {
        JVectorConfig config =
                new JVectorConfig(
                        "memory", 3, 16, 10, 50, tempDir.toString(), 10000, 10000, 500000);
        Path lmdbPath = tempDir.resolve("lmdb");
        try (JVectorVectorIndex index =
                new JVectorVectorIndex(
                        config,
                        text -> vec(1, 0, 0),
                        false,
                        useLmdb ? new LmdbIoBackend(lmdbPath) : null)) {
            index.indexWithEmbedding("ns", "updated", vec(1, 0, 0));
            index.indexWithEmbedding("ns", "other", vec(0, 1, 0));
            index.persist();
            index.indexWithEmbedding("ns", "updated", vec(-1, 0, 0));
            index.persist();
            assertEquals(
                    List.of(new VectorSearchResult("updated", "", 1)),
                    index.search("ns", vec(-1, 0, 0), 1));
        }
        try (VectorColdStore coldStore = coldStore(false, 100);
                JVectorVectorIndex reopened =
                        new JVectorVectorIndex(
                                config,
                                text -> vec(1, 0, 0),
                                false,
                                useLmdb ? new LmdbIoBackend(lmdbPath) : null)) {
            reopened.setColdStore(coldStore);
            assertEquals(
                    List.of(new VectorSearchResult("updated", "", 1)),
                    reopened.search("ns", vec(-1, 0, 0), 1));
            assertEquals(
                    List.of(new VectorSearchResult("other", "", 1)),
                    reopened.search("ns", vec(0, 1, 0), 1));
            reopened.indexWithEmbedding("ns", "third", vec(0, 0, 1));
            reopened.persist();
            assertEquals(
                    List.of(new VectorSearchResult("third", "", 1)),
                    reopened.search("ns", vec(0, 0, 1), 1));
            reopened.flushToCold("ns", List.of("updated"));
            assertEquals(
                    List.of(new VectorSearchResult("updated", "", 1)),
                    coldStore.search("ns", vec(-1, 0, 0), 1));
        }
    }

    @Test
    void jVectorIndex_tableFormatMergeMakesUpdatedWarmVectorAuthoritative() {
        JVectorConfig config =
                new JVectorConfig(
                        "memory", 3, 16, 10, 50, tempDir.toString(), 10000, 10000, 500000);
        try (VectorColdStore coldStore = coldStore(false, 100);
                JVectorVectorIndex index =
                        new JVectorVectorIndex(config, text -> vec(1f, 0f, 0f), true)) {
            index.setIvfPqConfig(new IvfPqConfig(3, 1, 1, 1, 10, 5, 100, 42, 1));
            index.setColdStore(coldStore);
            index.indexWithEmbedding("ns", "updated", vec(1, 0, 0));
            index.indexWithEmbedding("ns", "training", vec(-1, 0, 0));
            index.persist();
            index.flushToCold("ns", List.of("updated"));
            index.indexWithEmbedding("ns", "updated", vec(-1, 0, 0));
            index.persist();

            List<VectorSearchResult> hits = index.search("ns", vec(1, 0, 0), 2);
            assertTrue(hits.contains(new VectorSearchResult("updated", "", -1)));
            assertEquals(2, index.totalVectorCount("ns"));
        }
    }

    @Test
    void ivfWarmUpsertReplacesColdPosting() {
        IvfPqConfig config = new IvfPqConfig(3, 1, 1, 1, 10, 5, 100, 42, 1);
        try (IvfPqIndex index = new IvfPqIndex(config)) {
            index.initialize(List.of(vec(1, 0, 0), vec(-1, 0, 0)), List.of("updated", "training"));
            index.updateLocation("updated", VectorLocation.COLD, "prior");

            index.insert("updated", vec(-1, 0, 0));

            assertEquals(VectorLocation.WARM, index.getLocation("updated"));
            assertArrayEquals(vec(-1, 0, 0), index.getVector("updated"), 0.0001f);
            assertEquals(2, index.vectorCount());
            assertEquals(
                    1,
                    index.search(vec(-1, 0, 0), 10).stream()
                            .filter(candidate -> candidate.entryKey().equals("updated"))
                            .count());
        }
    }

    private VectorColdStore coldStore(boolean useLance, int capacity) {
        Path path = tempDir.resolve("cold");
        return useLance
                ? new LanceVectorColdStore(path, 3, capacity, false, 100, 1)
                : new FlatVectorColdStore(path, 3, capacity);
    }

    @Test
    void jVectorIndex_globalTopKUsesRawCosineAcrossTiers() {
        JVectorConfig config =
                new JVectorConfig(
                        "memory", 3, 16, 10, 50, tempDir.toString(), 10000, 10000, 500000);
        try (JVectorVectorIndex index = new JVectorVectorIndex(config, text -> vec(1f, 0f, 0f));
                FlatVectorColdStore coldStore =
                        new FlatVectorColdStore(tempDir.resolve("cold"), 3)) {
            index.setColdStore(coldStore);
            index.indexWithEmbedding("ns", "hot-positive", vec(0.6f, 0.8f, 0f));
            index.indexWithEmbedding("ns", "hot-negative", vec(-0.6f, 0.8f, 0f));
            coldStore.write(
                    "ns",
                    "block",
                    List.of(
                            new ColdVectorEntry("cold-positive", vec(0.8f, 0.6f, 0f), "positive"),
                            new ColdVectorEntry("cold-orthogonal", vec(0f, 1f, 0f), "orthogonal"),
                            new ColdVectorEntry(
                                    "cold-negative", vec(-0.8f, 0.6f, 0f), "negative")));

            List<VectorSearchResult> results = index.search("ns", vec(1f, 0f, 0f), 4);

            assertEquals(
                    List.of("cold-positive", "hot-positive", "cold-orthogonal", "hot-negative"),
                    results.stream().map(VectorSearchResult::entryKey).toList());
            assertEquals(
                    List.of(0.8f, 0.6f, 0f, -0.6f),
                    results.stream().map(VectorSearchResult::score).toList());
        }
    }

    @Test
    void jVectorIndex_failedColdWriteRetainsSearchableHotData() {
        JVectorConfig config =
                new JVectorConfig(
                        "memory", 3, 16, 10, 50, tempDir.toString(), 10000, 10000, 500000);
        VectorColdStore coldStore = mock(VectorColdStore.class);
        when(coldStore.tryWrite(anyString(), anyString(), anyList()))
                .thenThrow(new IllegalStateException("cold write failed"));
        try (JVectorVectorIndex index = new JVectorVectorIndex(config, text -> vec(1f, 0f, 0f))) {
            index.setColdStore(coldStore);
            index.indexWithEmbedding("ns", "key", vec(1f, 0f, 0f));

            assertThrows(
                    IllegalStateException.class, () -> index.flushToCold("ns", List.of("key")));

            List<VectorSearchResult> results = index.search("ns", vec(1f, 0f, 0f), 10);
            assertEquals(1, results.size());
            assertEquals("key", results.getFirst().entryKey());
            assertEquals(1f, results.getFirst().score(), 0.0001f);
        }
    }

    @Test
    void jVectorIndex_flushToCold_movesEntriesFromHotToCold() {
        JVectorConfig config =
                new JVectorConfig(
                        "memory", 3, 16, 10, 50, tempDir.toString(), 10000, 10000, 500000);
        EmbeddingProvider provider = text -> vec(1f, 0f, 0f);
        try (JVectorVectorIndex index = new JVectorVectorIndex(config, provider);
                FlatVectorColdStore coldStore =
                        new FlatVectorColdStore(tempDir.resolve("cold"), 3)) {

            index.setColdStore(coldStore);

            index.indexWithEmbedding("ns1", "key1", vec(1f, 0f, 0f));
            index.indexWithEmbedding("ns1", "key2", vec(0f, 1f, 0f));

            index.flushToCold("ns1", List.of("key1"));

            List<VectorSearchResult> results = index.search("ns1", vec(1f, 0f, 0f), 10);
            assertTrue(results.stream().anyMatch(r -> r.entryKey().equals("key1")));
            assertTrue(coldStore.hasColdData("ns1"));
        }
    }
}
