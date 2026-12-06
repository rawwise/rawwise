package io.github.rawwise.backend.wal;

public interface WALRecord {
    String BATCH_SHARD_STAGE = "BATCH_SHARD_STAGE";

    static WALRecord createBatchShardStage(String tableIdentifier, byte[] receipt) {
        return new DefaultWALRecord(
                -1, receipt, System.nanoTime(), -1, tableIdentifier, BATCH_SHARD_STAGE);
    }

    long sequence();

    String marker();

    byte[] value();

    long timestamp();

    long commitId();

    String uniqTableIdentifier();

    static WALRecord createSyncMarker(String tableIdentifier) {
        return new DefaultWALRecord(
                -1, new byte[0], System.nanoTime(), -1L, tableIdentifier, "SYNC_MARKER");
    }
}
