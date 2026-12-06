package io.github.rawwise.engine.vector;

import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.function.Predicate;

public interface VectorColdStore extends AutoCloseable {

    void write(String namespace, String blockId, List<ColdVectorEntry> entries);

    /**
     * Write entries before releasing the current copy. Return false if the store rejects the write.
     */
    default boolean tryWrite(String namespace, String blockId, List<ColdVectorEntry> entries) {
        write(namespace, blockId, entries);
        return true;
    }

    List<VectorSearchResult> search(String namespace, float[] queryEmbedding, int topK);

    /**
     * Return up to topK eligible hits. Stores with native filtering can apply eligibility during
     * ranking. The default progressively widens the search for legacy implementations.
     */
    default List<VectorSearchResult> search(
            String namespace, float[] queryEmbedding, int topK, Predicate<String> eligible) {
        if (topK <= 0) return List.of();
        int limit = topK;
        while (true) {
            List<VectorSearchResult> candidates = search(namespace, queryEmbedding, limit);
            List<VectorSearchResult> results = new ArrayList<>();
            for (VectorSearchResult candidate : candidates) {
                if (eligible.test(candidate.entryKey())) {
                    results.add(candidate);
                    if (results.size() == topK) return results;
                }
            }
            if (candidates.size() < limit || limit == Integer.MAX_VALUE) return results;
            limit = (int) Math.min(Integer.MAX_VALUE, 2L * limit);
        }
    }

    void delete(String namespace, Collection<String> entryKeys);

    boolean hasColdData(String namespace);

    default float[] readVector(String namespace, String entryKey) {
        return null;
    }

    default String readL0Abstract(String namespace, String entryKey) {
        return null;
    }

    @Override
    default void close() {}
}
