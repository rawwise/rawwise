package io.github.rawwise.engine.txn.ingest;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.datatype.jdk8.Jdk8Module;
import io.github.rawwise.common.collection.iterator.CloseableIterator;
import io.github.rawwise.metastore.InMemoryMetastore;
import io.github.rawwise.metastore.KeyValue;
import io.github.rawwise.metastore.Metastore;
import io.github.rawwise.metastore.Mutation;
import io.github.rawwise.metastore.Precondition;
import io.github.rawwise.metastore.RocksdbMetastore;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import lombok.extern.slf4j.Slf4j;

/**
 * based on Metastore {@link GlobalCommitMarkerStore} implementation.
 *
 * <p>Metastore key pattern: /commit_marker/{catalog}/{db}/{table}/{batchId}
 *
 * <p>serializationformat: JSON(Jackson ObjectMapper), support Java records and
 * List&lt;ShardRef&gt;.
 *
 * <p>CAS semantics:
 *
 * <ul>
 *   <li>{@link #create} — NotExists(key): ensure marker onlycreateonetime(notrollbackboundary)
 * </ul>
 *
 * <p>concurrentcontention(E2E-006b): two batch while CAS sameone marker → onlyonesuccess,
 * failpartyreturn false.
 */
@Slf4j
public class MetastoreGlobalCommitMarkerStore implements GlobalCommitMarkerStore {

    private static final String KEY_PREFIX = "/commit_marker/";

    private final Metastore metastore;
    private final ObjectMapper objectMapper;

    public MetastoreGlobalCommitMarkerStore(Metastore metastore) {
        this.metastore = Objects.requireNonNull(metastore, "metastore must not be null");
        this.objectMapper = createObjectMapper();
    }

    public final boolean usesMetastore(Metastore expected) {
        return getClass() == MetastoreGlobalCommitMarkerStore.class && metastore == expected;
    }

    // A timed-out remote CAS can still write after an in-process routing fence is released.
    public final boolean usesLocalCasOn(Metastore expected) {
        return getClass() == MetastoreGlobalCommitMarkerStore.class
                && metastore == expected
                && (metastore.getClass() == InMemoryMetastore.class
                        || metastore.getClass() == RocksdbMetastore.class);
    }

    private static ObjectMapper createObjectMapper() {
        ObjectMapper mapper = new ObjectMapper();
        mapper.registerModule(new Jdk8Module());
        mapper.configure(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS, false);
        mapper.configure(
                com.fasterxml.jackson.databind.DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES,
                false);
        return mapper;
    }

    @Override
    public boolean create(GlobalCommitMarker marker) throws IOException {
        return create(marker, null);
    }

    public final boolean create(GlobalCommitMarker marker, Precondition routeFence)
            throws IOException {
        Objects.requireNonNull(marker, "marker must not be null");
        byte[] key =
                buildKey(marker.catalog(), marker.database(), marker.table(), marker.batchId());
        byte[] value = serialize(marker);
        var absent = new Precondition.NotExists(key);
        boolean success =
                metastore.compareAndSwap(
                        routeFence == null ? List.of(absent) : List.of(routeFence, absent),
                        List.of(new Mutation.Put(key, value)));
        if (success) {
            log.info(
                    "Created GlobalCommitMarker: batchId={} table={}.{}.{} commitTs={} state={}",
                    marker.batchId(),
                    marker.catalog(),
                    marker.database(),
                    marker.table(),
                    marker.commitTs(),
                    marker.state());
        } else {
            log.warn(
                    "GlobalCommitMarker CAS rejected: batchId={} table={}.{}.{}",
                    marker.batchId(),
                    marker.catalog(),
                    marker.database(),
                    marker.table());
        }
        return success;
    }

    @Override
    public Optional<GlobalCommitMarker> load(String batchId) throws IOException {
        if (batchId == null || batchId.isBlank()) {
            throw new IllegalArgumentException("batchId must not be blank");
        }
        byte[] prefix = KEY_PREFIX.getBytes(StandardCharsets.UTF_8);
        String suffix = "/" + batchId;
        GlobalCommitMarker match = null;
        try (CloseableIterator<KeyValue> it = metastore.scan(prefix)) {
            while (it.hasNext()) {
                KeyValue kv = it.next();
                String keyStr = new String(kv.key(), StandardCharsets.UTF_8);
                if (!keyStr.endsWith(suffix)) continue;
                var marker = deserialize(kv.value());
                if (!batchId.equals(marker.batchId())) continue;
                if (match != null)
                    throw new IOException("Batch ID is ambiguous without a table: " + batchId);
                match = marker;
            }
        }
        return Optional.ofNullable(match);
    }

    public Optional<GlobalCommitMarker> loadForTable(String tableId, String batchId)
            throws IOException {
        String[] parts = tableId.split("\\.", -1);
        if (parts.length != 3
                || java.util.Arrays.stream(parts).anyMatch(String::isBlank)
                || tableId.contains("/")
                || batchId.isBlank()
                || batchId.contains("/")) {
            throw new IllegalArgumentException("Invalid qualified table or batch ID");
        }
        var data = metastore.get(buildKey(parts[0], parts[1], parts[2], batchId));
        if (data.isEmpty()) return Optional.empty();
        var marker = deserialize(data.orElseThrow());
        if (!tableId.equals(marker.tableId()) || !batchId.equals(marker.batchId())) {
            throw new IOException("Batch decision does not match its metastore key");
        }
        return Optional.of(marker);
    }

    @Override
    public List<GlobalCommitMarker> loadByTable(String catalog, String database, String table)
            throws IOException {
        Objects.requireNonNull(catalog, "catalog must not be null");
        Objects.requireNonNull(database, "database must not be null");
        Objects.requireNonNull(table, "table must not be null");
        byte[] prefix = buildTablePrefix(catalog, database, table);
        List<GlobalCommitMarker> markers = new ArrayList<>();
        try (CloseableIterator<KeyValue> it = metastore.scan(prefix)) {
            while (it.hasNext()) {
                KeyValue kv = it.next();
                markers.add(deserialize(kv.value()));
            }
        }
        return markers;
    }

    private byte[] buildKey(String catalog, String database, String table, String batchId) {
        return (KEY_PREFIX + catalog + "/" + database + "/" + table + "/" + batchId)
                .getBytes(StandardCharsets.UTF_8);
    }

    private byte[] buildTablePrefix(String catalog, String database, String table) {
        return (KEY_PREFIX + catalog + "/" + database + "/" + table + "/")
                .getBytes(StandardCharsets.UTF_8);
    }

    private byte[] serialize(GlobalCommitMarker marker) throws IOException {
        return objectMapper.writeValueAsBytes(marker);
    }

    private GlobalCommitMarker deserialize(byte[] data) throws IOException {
        return objectMapper.readValue(data, GlobalCommitMarker.class);
    }
}
