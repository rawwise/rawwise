package io.github.rawwise.engine.storage;

import com.google.common.base.Throwables;
import io.github.rawwise.backend.routing.ShardRecoveryRecord;
import io.github.rawwise.backend.wal.DefaultWALRecord;
import io.github.rawwise.backend.wal.NwlWALReader;
import io.github.rawwise.backend.wal.TxnWALRecord;
import io.github.rawwise.backend.wal.TxnWALRecordCodec;
import io.github.rawwise.backend.wal.WALConfig;
import io.github.rawwise.backend.wal.WALRecord;
import io.github.rawwise.backend.wal.WALRecordCodec;
import io.github.rawwise.backend.wal.WALWriter;
import io.github.rawwise.engine.storage.block.ColdDataBlock;
import io.github.rawwise.engine.storage.block.DataBlock;
import io.github.rawwise.engine.storage.block.catalog.ManifestBackedBlockCatalog;
import io.github.rawwise.engine.storage.manifest.SnapshotManager;
import io.github.rawwise.engine.storage.spi.Storage;
import io.github.rawwise.engine.storage.table.TableStore;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.function.BiConsumer;
import java.util.function.BiFunction;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import lombok.extern.slf4j.Slf4j;
import org.apache.hadoop.conf.Configuration;

@Slf4j
public class RecoveryManager {

    public record RecoveryContext(
            StorageManager storageManager,
            String basePath,
            long instanceMappedBytes,
            Configuration hadoopConf,
            WALConfig walConfig,
            DurabilityLevel durabilityLevel,
            boolean failOnError,
            Supplier<Integer> writableNumSupplier,
            Function<String, TableStore> tableStoreFactory,
            BiConsumer<String, LmdbInstance> writableInstanceRegistrar,
            BiConsumer<String, LmdbInstance> readOnlyInstanceRegistrar,
            BiConsumer<Long, Long> memoryTracker,
            Function<String, LmdbInstance> currentWritableProvider,
            BiConsumer<String, CompletableFuture<String>> instanceRegistrar,
            BiFunction<String, Long, LmdbInstance> newInstanceCreator,
            Supplier<Boolean> memoryAvailableChecker,
            Runnable syncFlushTrigger) {
        public static RecoveryContextBuilder builder() {
            return new RecoveryContextBuilder();
        }
    }

    private final RecoveryContext ctx;
    private volatile io.github.rawwise.metastore.Metastore metastore;

    public RecoveryManager(RecoveryContext ctx) {
        this.ctx = ctx;
    }

    public void setMetastore(io.github.rawwise.metastore.Metastore metastore) {
        this.metastore = metastore;
    }

    public void loadExistInstance(
            Supplier<Boolean> memoryAvailableChecker,
            Runnable syncFlushTrigger,
            Function<String, TableStore> tableStoreLookup) {
        List<LmdbInstance> originalTxnTargets = new ArrayList<>();
        log.info("Starting to load existing LMDB instances from {}", ctx.basePath());
        try {
            if (!ctx.storageManager().localDirectoryExists(ctx.basePath())) {
                return;
            }
            List<String> instanceDirs = ctx.storageManager().listAllInstanceDirs(ctx.basePath());
            for (String instanceDir : instanceDirs) {
                String instanceId = instanceDir.substring(instanceDir.lastIndexOf('/') + 1);
                String tableIdentifier = parseTableIdentifier(instanceId);
                try {
                    if (memoryAvailableChecker != null && !memoryAvailableChecker.get()) {
                        if (syncFlushTrigger != null) {
                            syncFlushTrigger.run();
                        }
                        if (memoryAvailableChecker != null && !memoryAvailableChecker.get()) {
                            log.error("Still no memory after flush. Skip loading {}", instanceId);
                            continue;
                        }
                    }
                    Path instancePath = Paths.get(ctx.basePath(), instanceDir);
                    LmdbInstance instance =
                            new LmdbInstance(
                                    instanceId,
                                    instancePath.getParent(),
                                    ctx.instanceMappedBytes());
                    ctx.memoryTracker().accept(instance.getTotalUsageSize(), 0L);
                    ctx.instanceRegistrar()
                            .accept(instanceId, CompletableFuture.completedFuture(instanceId));

                    int writableNum = ctx.writableNumSupplier().get();
                    TableStore tableStore = tableStoreLookup.apply(tableIdentifier);

                    if (instance.readOnly()) {
                        ctx.readOnlyInstanceRegistrar().accept(tableIdentifier, instance);
                    } else if (tableStore.remainingWritable() < writableNum) {
                        ctx.writableInstanceRegistrar().accept(tableIdentifier, instance);
                    } else {
                        instance.markAsReadOnly();
                        ctx.readOnlyInstanceRegistrar().accept(tableIdentifier, instance);
                        log.warn(
                                "Max writable limit reached. Loaded instance {} as read-only.",
                                instanceId);
                    }
                    if ("_default".equals(tableIdentifier)) {
                        originalTxnTargets.add(instance);
                    }
                    log.info("Loaded existing instance: {}", instanceId);
                } catch (Exception e) {
                    log.error(
                            "Failed to load instance: {}, exception is {}",
                            instanceId,
                            Throwables.getStackTraceAsString(e));
                }
            }
        } catch (IOException e) {
            log.error("Failed to scan existing instances from {}", ctx.basePath(), e);
        }

        if (ctx.walConfig() != null && ctx.durabilityLevel().isWalRequired()) {
            recoverFromWAL(ctx.failOnError(), originalTxnTargets);
        } else if (ctx.durabilityLevel() == DurabilityLevel.PROCESS) {
            log.info(
                    "Durability level is PROCESS, skipping WAL recovery. Data in LMDB is intact after process restart.");
        } else {
            log.warn(
                    "Durability level is NODE but WAL config is not available. "
                            + "This indicates a configuration inconsistency. WAL recovery skipped.");
        }

        recoverFastPathFromWAL();
    }

    public void recoverFastPathFromWAL() {
        String fastPathWalDir = ctx.basePath() + "/wal/fastpath";
        try {
            if (!ctx.storageManager().localDirectoryExists(fastPathWalDir)) {
                log.info(
                        "FastPath WAL directory does not exist, skipping recovery: {}",
                        fastPathWalDir);
                return;
            }
        } catch (IOException e) {
            throw new IllegalStateException(
                    "Cannot check FastPath WAL directory " + fastPathWalDir, e);
        }

        log.info("Starting FastPath WAL recovery from {}", fastPathWalDir);
        try {
            io.github.rawwise.engine.txn.wal.NwlBackedFastPathWalReader reader =
                    new io.github.rawwise.engine.txn.wal.NwlBackedFastPathWalReader(
                            fastPathWalDir, ctx.hadoopConf());
            List<io.github.rawwise.engine.txn.wal.FastPathWalReader.FastPathReplayEntry> entries =
                    reader.scanReplayEntries();

            if (entries.isEmpty()) {
                log.info("No FastPath WAL replay entries found");
                return;
            }

            // Without a trusted version envelope, only empty or already-final keys are safe.
            var finalEntries =
                    new java.util.HashMap<
                            String,
                            io.github.rawwise.engine.txn.wal.FastPathWalReader
                                    .FastPathReplayEntry>();
            for (var entry : entries) {
                String key =
                        entry.tableId()
                                + ":"
                                + java.util.Base64.getEncoder().encodeToString(entry.keyBytes());
                finalEntries.put(key, entry);
            }
            for (var entry : finalEntries.values()) {
                LmdbInstance instance = ctx.currentWritableProvider().apply(entry.tableId());
                if (instance == null)
                    throw new IllegalStateException("Missing replay target: " + entry.tableId());
                var instances = new java.util.HashSet<LmdbInstance>();
                instances.add(instance);
                TableStore table = ctx.tableStoreFactory().apply(entry.tableId());
                if (table == null) {
                    throw new IllegalStateException("Missing replay table: " + entry.tableId());
                }
                instances.addAll(table.getAllInstancesDescending());
                instances.addAll(table.pendingInstances().values());
                byte[] expected =
                        "DELETE".equals(entry.writeType())
                                ? io.github.rawwise.engine.storage.codec.NullableValueCodec
                                        .encodeTombstone(entry.commitTs())
                                : entry.valueBytes();
                for (LmdbInstance candidate : instances) {
                    byte[] existing = candidate.get(entry.keyBytes());
                    if (existing != null && !java.util.Arrays.equals(existing, expected)) {
                        throw new IllegalStateException(
                                "Cannot prove replay version ordering for table="
                                        + entry.tableId());
                    }
                }
            }
            int successCount = 0;
            int failureCount = 0;
            int skippedCount = 0;

            for (io.github.rawwise.engine.txn.wal.FastPathWalReader.FastPathReplayEntry entry :
                    finalEntries.values()) {
                try {
                    LmdbInstance instance = ctx.currentWritableProvider().apply(entry.tableId());
                    if (instance == null) {
                        throw new IllegalStateException(
                                "No FastPath replay target for " + entry.tableId());
                    }
                    boolean delete = "DELETE".equals(entry.writeType());
                    if (!delete && entry.valueBytes() == null) {
                        throw new IllegalStateException(
                                "Missing FastPath value for " + entry.tableId());
                    }
                    byte[] replayValue =
                            delete
                                    ? io.github.rawwise.engine.storage.codec.NullableValueCodec
                                            .encodeTombstone(entry.commitTs())
                                    : entry.valueBytes();
                    io.github.rawwise.engine.storage.LmdbInstance.PutStatus putStatus =
                            instance.put(entry.keyBytes(), replayValue);
                    if (putStatus
                            == io.github.rawwise.engine.storage.LmdbInstance.PutStatus.SUCCESS) {
                        successCount++;
                    } else {
                        log.warn(
                                "FastPath WAL replay: put failed for table={} keyLen={} status={}",
                                entry.tableId(),
                                entry.keyBytes().length,
                                putStatus);
                        failureCount++;
                    }
                } catch (Exception e) {
                    log.warn(
                            "FastPath WAL replay: failed for table={} commitTs={}: {}",
                            entry.tableId(),
                            entry.commitTs(),
                            e.getMessage());
                    failureCount++;
                }
            }

            log.info(
                    "FastPath WAL recovery completed — total={}, success={}, failure={}, skipped={}",
                    entries.size(),
                    successCount,
                    failureCount,
                    skippedCount);
            if (failureCount > 0) {
                throw new IllegalStateException("FastPath WAL replay failures: " + failureCount);
            }
        } catch (Exception e) {
            throw new IllegalStateException("FastPath WAL recovery failed; retaining WAL", e);
        }
    }

    public void recoverFromWAL() {
        recoverFromWAL(true);
    }

    public void recoverFromWAL(boolean failOnError) {
        recoverFromWAL(failOnError, List.of());
    }

    private void recoverFromWAL(boolean failOnError, List<LmdbInstance> originalTxnTargets) {
        String walPath;
        boolean isHdfs = ctx.walConfig() != null && ctx.walConfig().isHdfsEnabled();

        if (isHdfs) {
            walPath = ctx.walConfig().hdfsBasePath() + "/" + ctx.walConfig().executorId();
            log.info("Starting WAL recovery from HDFS: {}", walPath);
        } else {
            walPath = ctx.basePath() + "/wal";
            try {
                if (!ctx.storageManager().localDirectoryExists(walPath)) {
                    log.info("WAL directory does not exist, skipping recovery: {}", walPath);
                    return;
                }
            } catch (IOException e) {
                log.info("WAL directory check failed, skipping recovery: {}", walPath);
                return;
            }
            log.info("Starting WAL recovery from local: {}", walPath);
        }

        int totalRecords = 0;
        int successCount = 0;
        int failureCount = 0;
        int skippedCount = 0;
        var history = readWalHistory(walPath);
        var transactions = history.stream().filter(RecoveryManager::isTypedTransaction).toList();
        boolean transactionEvidenceFound = !transactions.isEmpty();

        try {
            verifyInstalledTransactions(transactions, originalTxnTargets);
            List<WALRecord> unflushedRecords =
                    NwlWALReader.filterUnflushed(history).stream()
                            .filter(record -> !isTypedTransaction(record))
                            .toList();
            if (unflushedRecords.isEmpty()) {
                log.info("No unflushed ordinary WAL records found");
                return;
            }

            totalRecords = unflushedRecords.size();
            log.info("Found {} unflushed WAL records to replay", totalRecords);

            if (unflushedRecords.stream()
                    .anyMatch(r -> "ABORT".equals(r.marker()) && r.commitId() <= 0)) {
                throw new IllegalStateException(
                        "Uncorrelated legacy WAL ABORT; manual reconciliation required");
            }
            Set<String> abortedWrites =
                    unflushedRecords.stream()
                            .filter(r -> "ABORT".equals(r.marker()))
                            .map(r -> r.uniqTableIdentifier() + ":" + r.commitId())
                            .collect(Collectors.toSet());
            Map<String, List<WALRecord>> recordsByTable =
                    unflushedRecords.stream()
                            .filter(r -> !"ABORT".equals(r.marker()))
                            .filter(
                                    r ->
                                            !abortedWrites.contains(
                                                    r.uniqTableIdentifier() + ":" + r.commitId()))
                            .filter(r -> r.value().length > 0)
                            .collect(
                                    Collectors.groupingBy(
                                            record -> {
                                                String tableId =
                                                        extractTableIdFromWALRecord(record.value());
                                                return tableId != null ? tableId : "unknown";
                                            }));

            if (transactionEvidenceFound && recordsByTable.containsKey("_default")) {
                throw new IllegalStateException(
                        "Ordinary WAL redo overlaps the managed transaction target");
            }
            ReplayResult replayResult = replayWALRecordsWithStats(recordsByTable);
            successCount = replayResult.successCount;
            failureCount = replayResult.failureCount;
            skippedCount = replayResult.skippedCount;

            if (transactionEvidenceFound && (failureCount != 0 || skippedCount != 0)) {
                throw new IllegalStateException(
                        "Incomplete ordinary replay in shared transaction WAL");
            }
            if (!isHdfs && !transactionEvidenceFound && failureCount == 0 && skippedCount == 0) {
                ctx.storageManager().cleanupWALFiles("wal");
            }
            log.info(
                    "WAL recovery completed — total={}, success={}, failure={}, skipped={}"
                            + (isHdfs
                                    ? " (HDFS files retained for cross-node recovery)"
                                    : " (local cleanup only after all ordinary rows apply and without transaction history)"),
                    totalRecords,
                    successCount,
                    failureCount,
                    skippedCount);

        } catch (Exception e) {
            log.error("WAL recovery failed", e);
            if (transactionEvidenceFound) {
                throw new IllegalStateException(
                        "Cannot verify transaction WAL recovery; retaining evidence", e);
            }
            if (failOnError && ctx.durabilityLevel().isWalRequired()) {
                throw new RuntimeException(
                        "WAL recovery failed in NODE durability mode, blocking startup", e);
            }
        }

        if (failOnError && ctx.durabilityLevel().isWalRequired() && failureCount > 0) {
            throw new RuntimeException(
                    "WAL recovery had "
                            + failureCount
                            + " failures in NODE durability mode, blocking startup. "
                            + "Set -Drawwise.storage.recovery.fail-on-error=false to continue.");
        }
    }

    private static boolean isTypedTransaction(WALRecord record) {
        return "DATA".equals(record.marker()) && isTxnWALRecord(record.value());
    }

    /**
     * The production orchestrators write row images and this marker atomically to a managed
     * _default instance. A generic WAL sync marker does not identify that physical target or attest
     * that the transaction's rows have moved to cold storage.
     */
    private void verifyInstalledTransactions(
            List<WALRecord> transactions, List<LmdbInstance> originalTxnTargets) {
        for (var transaction : groupTxnRecordsByTxnId(transactions).entrySet()) {
            long txnId = transaction.getKey();
            var records = transaction.getValue();
            var begins =
                    records.stream()
                            .filter(record -> record.type() == TxnWALRecord.Type.TXN_BEGIN)
                            .toList();
            var data =
                    records.stream()
                            .filter(record -> record.type() == TxnWALRecord.Type.TXN_DATA)
                            .toList();
            if (begins.size() != 1
                    || txnId <= 0
                    || data.stream()
                            .anyMatch(
                                    row -> !begins.getFirst().tableIds().contains(row.tableId()))) {
                throw new IllegalStateException(
                        "Cannot establish WAL transaction identity for " + txnId);
            }
            boolean committed =
                    records.stream().anyMatch(r -> r.type() == TxnWALRecord.Type.TXN_COMMIT);
            boolean aborted =
                    records.stream().anyMatch(r -> r.type() == TxnWALRecord.Type.TXN_ABORT);
            boolean prepared =
                    records.stream().anyMatch(r -> r.type() == TxnWALRecord.Type.TXN_PREPARED);

            if ((committed && aborted)
                    || records.stream()
                            .anyMatch(
                                    r ->
                                            r.type() == TxnWALRecord.Type.TXN_COMMIT
                                                    && r.commitTs() != txnId)) {
                throw new IllegalStateException(
                        "Conflicting WAL transaction decisions for " + txnId);
            }
            if (!prepared && (!committed || data.isEmpty())) {
                continue;
            }
            byte[] markerKey = ("__commit_marker__:" + txnId).getBytes(StandardCharsets.UTF_8);
            if (!committed
                    || !prepared
                    || data.isEmpty()
                    || originalTxnTargets.stream()
                            .noneMatch(
                                    instance ->
                                            Arrays.equals(
                                                    instance.get(markerKey), new byte[] {1}))) {
                throw new IllegalStateException(
                        "Missing an installed committed transaction at its original target: "
                                + txnId);
            }
        }
    }

    private record ReplayResult(int successCount, int failureCount, int skippedCount) {}

    private ReplayResult replayWALRecordsWithStats(Map<String, List<WALRecord>> recordsByTable) {
        int totalRecords = 0;
        int failedRecords = 0;
        int skippedRecords = 0;

        for (Map.Entry<String, List<WALRecord>> entry : recordsByTable.entrySet()) {
            String tableIdentifier = entry.getKey();
            List<WALRecord> records = entry.getValue();

            log.info("Replaying {} WAL records for table {}", records.size(), tableIdentifier);

            TableStore tableStore = ctx.tableStoreFactory().apply(tableIdentifier);
            LmdbInstance instance = ctx.currentWritableProvider().apply(tableIdentifier);
            if (instance == null) {
                if (ctx.newInstanceCreator() != null) {
                    if (ctx.memoryAvailableChecker() != null
                            && !ctx.memoryAvailableChecker().get()) {
                        if (ctx.syncFlushTrigger() != null) {
                            ctx.syncFlushTrigger().run();
                        }
                        if (ctx.memoryAvailableChecker() != null
                                && !ctx.memoryAvailableChecker().get()) {
                            log.warn(
                                    "Cannot create new instance for table {}: memory unavailable",
                                    tableIdentifier);
                            skippedRecords += records.size();
                            continue;
                        }
                    }
                    try {
                        instance =
                                ctx.newInstanceCreator()
                                        .apply(tableIdentifier, ctx.instanceMappedBytes());
                        if (instance != null) {
                            ctx.memoryTracker().accept(instance.getTotalUsageSize(), 0L);
                            ctx.instanceRegistrar()
                                    .accept(
                                            instance.instanceId(),
                                            CompletableFuture.completedFuture(
                                                    instance.instanceId()));
                            ctx.writableInstanceRegistrar().accept(tableIdentifier, instance);
                            log.info(
                                    "Created new instance for table {} during WAL replay",
                                    tableIdentifier);
                        }
                    } catch (Exception e) {
                        log.error(
                                "Failed to create new instance for table {} during WAL replay: {}",
                                tableIdentifier,
                                e.getMessage());
                    }
                }
                if (instance == null) {
                    log.warn(
                            "Cannot replay WAL for table {}: no writable instance available and newInstanceCreator failed, skipping {} records",
                            tableIdentifier,
                            records.size());
                    skippedRecords += records.size();
                    continue;
                }
            }

            for (WALRecord record : records) {
                totalRecords++;
                try {
                    byte[] key = extractKeyFromWALRecord(record);
                    byte[] encodedValue = extractValueFromWALRecord(record.value());
                    LmdbInstance.PutStatus status = instance.put(key, encodedValue);
                    if (status != LmdbInstance.PutStatus.SUCCESS) {
                        log.warn(
                                "WAL replay put returned {} for key in table {} at seq={}",
                                status,
                                tableIdentifier,
                                record.sequence());
                        failedRecords++;
                    }
                } catch (Exception e) {
                    log.error(
                            "Failed to replay WAL record for table {} at seq={}: {}",
                            tableIdentifier,
                            record.sequence(),
                            e.getMessage());
                    failedRecords++;
                }
            }
        }

        if (totalRecords > 0 && (double) failedRecords / totalRecords > 0.1) {
            throw new RuntimeException(
                    "WAL replay failure rate exceeded 10%: "
                            + failedRecords
                            + "/"
                            + totalRecords
                            + " records failed. "
                            + "Aborting recovery to prevent inconsistent state.");
        }

        if (failedRecords > 0) {
            log.warn(
                    "WAL replay completed with {} failures out of {} records",
                    failedRecords,
                    totalRecords);
        }

        return new ReplayResult(
                totalRecords - failedRecords - skippedRecords, failedRecords, skippedRecords);
    }

    public void recoverWithTxnBoundaries(
            Function<Long, Boolean> txnCommitChecker,
            WALWriter walWriter,
            BiConsumer<String, Long> versionTrackerRestorer) {
        String walPath;
        boolean isHdfs = ctx.walConfig() != null && ctx.walConfig().isHdfsEnabled();

        if (isHdfs) {
            walPath = ctx.walConfig().hdfsBasePath() + "/" + ctx.walConfig().executorId();
            log.info("Starting txn-boundary WAL recovery from HDFS: {}", walPath);
        } else {
            walPath = ctx.basePath() + "/wal";
            try {
                if (!ctx.storageManager().localDirectoryExists(walPath)) {
                    log.info(
                            "WAL directory does not exist, skipping txn-boundary recovery: {}",
                            walPath);
                    return;
                }
            } catch (IOException e) {
                log.info("WAL directory check failed, skipping txn-boundary recovery: {}", walPath);
                return;
            }
            log.info("Starting txn-boundary WAL recovery from local: {}", walPath);
        }

        try {
            NwlWALReader reader = createWALReader(walPath, ctx.hadoopConf());
            List<WALRecord> unflushedRecords = reader.readUnflushed();
            reader.close();

            if (unflushedRecords.isEmpty()) {
                log.info("No unflushed WAL records found for txn-boundary recovery");
                return;
            }

            recoverWithTxnBoundaries(
                    unflushedRecords, txnCommitChecker, walWriter, versionTrackerRestorer);

            if (!isHdfs) {
                ctx.storageManager().cleanupWALFiles("wal");
            }
            log.info(
                    "Txn-boundary WAL recovery completed"
                            + (isHdfs
                                    ? " (HDFS files retained for cross-node recovery)"
                                    : " and cleanup done"));

        } catch (Exception e) {
            throw new IllegalStateException(
                    "Txn-boundary WAL recovery failed; retaining evidence and blocking startup", e);
        }
    }

    void recoverWithTxnBoundaries(
            List<WALRecord> unflushedRecords,
            Function<Long, Boolean> txnCommitChecker,
            WALWriter walWriter,
            BiConsumer<String, Long> versionTrackerRestorer) {
        boolean hasTxnRecords = unflushedRecords.stream().anyMatch(r -> isTxnWALRecord(r.value()));

        if (!hasTxnRecords) {
            log.info("No TXN boundary records found, falling back to legacy WAL recovery");
            if (unflushedRecords.stream()
                    .anyMatch(r -> "ABORT".equals(r.marker()) && r.commitId() <= 0)) {
                throw new IllegalStateException(
                        "Uncorrelated legacy WAL ABORT; manual reconciliation required");
            }
            Set<String> abortedWrites =
                    unflushedRecords.stream()
                            .filter(r -> "ABORT".equals(r.marker()))
                            .map(r -> r.uniqTableIdentifier() + ":" + r.commitId())
                            .collect(Collectors.toSet());
            Map<String, List<WALRecord>> recordsByTable =
                    unflushedRecords.stream()
                            .filter(r -> !"ABORT".equals(r.marker()))
                            .filter(
                                    r ->
                                            !abortedWrites.contains(
                                                    r.uniqTableIdentifier() + ":" + r.commitId()))
                            .filter(r -> r.value().length > 0)
                            .collect(
                                    Collectors.groupingBy(
                                            record -> {
                                                String tableId =
                                                        extractTableIdFromWALRecord(record.value());
                                                return tableId != null ? tableId : "unknown";
                                            }));
            ReplayResult result = replayWALRecordsWithStats(recordsByTable);
            if (result.failureCount() > 0 || result.skippedCount() > 0) {
                throw new IllegalStateException("Incomplete legacy WAL replay; retaining evidence");
            }
            return;
        }

        if (unflushedRecords.stream().anyMatch(r -> !isTxnWALRecord(r.value()))) {
            throw new IllegalStateException(
                    "Mixed transaction and non-transaction WAL records; retaining evidence");
        }

        Map<Long, List<TxnWALRecord>> txnGroups = groupTxnRecordsByTxnId(unflushedRecords);
        log.info("Found {} transaction groups in WAL", txnGroups.size());

        Map<Long, List<TxnWALRecord>> committedTxns = new LinkedHashMap<>();
        Map<Long, List<TxnWALRecord>> preparedTxns = new LinkedHashMap<>();

        for (Map.Entry<Long, List<TxnWALRecord>> entry : txnGroups.entrySet()) {
            Long txnId = entry.getKey();
            List<TxnWALRecord> records = entry.getValue();

            boolean hasCommit =
                    records.stream().anyMatch(r -> r.type() == TxnWALRecord.Type.TXN_COMMIT);
            boolean hasAbort =
                    records.stream().anyMatch(r -> r.type() == TxnWALRecord.Type.TXN_ABORT);
            boolean hasPrepared =
                    records.stream().anyMatch(r -> r.type() == TxnWALRecord.Type.TXN_PREPARED);

            if (hasCommit && hasAbort) {
                throw new IllegalStateException("Conflicting COMMIT and ABORT for txn " + txnId);
            }
            if (hasCommit) {
                committedTxns.put(txnId, records);
            } else if (hasAbort) {
                continue;
            } else if (hasPrepared) {
                try {
                    if (txnCommitChecker == null
                            || !Boolean.TRUE.equals(txnCommitChecker.apply(txnId))) {
                        throw new IllegalStateException("Commit not confirmed for txn " + txnId);
                    }
                } catch (Exception e) {
                    throw new IllegalStateException(
                            "UNKNOWN decision for txn " + txnId + "; retaining evidence", e);
                }
                preparedTxns.put(txnId, records);
            } else {
                throw new IllegalStateException(
                        "UNKNOWN decision for incomplete txn " + txnId + "; retaining evidence");
            }
        }

        for (Map.Entry<Long, List<TxnWALRecord>> entry : preparedTxns.entrySet()) {
            Long txnId = entry.getKey();
            List<TxnWALRecord> records = entry.getValue();
            handlePreparedTransaction(txnId, records, walWriter);
        }

        for (Map.Entry<Long, List<TxnWALRecord>> entry : committedTxns.entrySet()) {
            replayTxnDataToLMDB(entry.getValue());
            log.info("Replayed committed transaction {}", entry.getKey());
        }

        if (versionTrackerRestorer != null) {
            restoreShardVersionTracker(committedTxns, preparedTxns, versionTrackerRestorer);
        }
    }

    static boolean isTxnWALRecord(byte[] data) {
        if (data == null || data.length == 0) {
            return false;
        }
        byte firstByte = data[0];
        // v1 format: type byte in range [TXN_BEGIN, TXN_ABORT]
        if (firstByte >= WALRecordCodec.RECORD_TYPE_TXN_BEGIN
                && firstByte <= WALRecordCodec.RECORD_TYPE_TXN_ABORT) {
            return true;
        }
        // v2 format: type byte has V2_MARKER (0x80) set, e.g. 0x80 | TXN_DATA = 0x84
        if (TxnWALRecordCodec.isV2Format(data)) {
            return true;
        }
        return false;
    }

    private Map<Long, List<TxnWALRecord>> groupTxnRecordsByTxnId(List<WALRecord> records) {
        Map<Long, List<TxnWALRecord>> txnGroups = new LinkedHashMap<>();
        for (WALRecord record : records) {
            if (record.value() == null || record.value().length == 0) {
                continue;
            }
            if (!isTxnWALRecord(record.value())) {
                continue;
            }
            try {
                TxnWALRecord txnRecord = TxnWALRecordCodec.decode(record.value());
                txnGroups.computeIfAbsent(txnRecord.txnId(), k -> new ArrayList<>()).add(txnRecord);
            } catch (Exception e) {
                throw new IllegalStateException(
                        "Cannot decode transaction WAL record at seq=" + record.sequence(), e);
            }
        }
        return txnGroups;
    }

    private void handlePreparedTransaction(
            Long txnId, List<TxnWALRecord> records, WALWriter walWriter) {
        writeTxnCommitToWAL(txnId, records, walWriter);
        replayTxnDataToLMDB(records);
        log.info("Resolved PREPARED transaction {} as COMMITTED (Metastore confirmed)", txnId);
    }

    private void replayTxnDataToLMDB(List<TxnWALRecord> records) {
        Map<String, List<TxnWALRecord>> dataByTable = new LinkedHashMap<>();
        for (TxnWALRecord record : records) {
            if (record.type() == TxnWALRecord.Type.TXN_DATA) {
                String tableId = record.tableId() != null ? record.tableId() : "unknown";
                dataByTable.computeIfAbsent(tableId, k -> new ArrayList<>()).add(record);
            }
        }

        for (Map.Entry<String, List<TxnWALRecord>> entry : dataByTable.entrySet()) {
            String tableId = entry.getKey();
            List<TxnWALRecord> dataRecords = entry.getValue();
            LmdbInstance instance = ctx.currentWritableProvider().apply(tableId);
            if (instance == null) {
                throw new IllegalStateException(
                        "Cannot replay txn data: no writable instance for table " + tableId);
            }

            for (TxnWALRecord dataRecord : dataRecords) {
                try {
                    byte[] key = dataRecord.key();
                    byte[] encodedValue = dataRecord.value();
                    LmdbInstance.PutStatus status = instance.put(key, encodedValue);
                    if (status != LmdbInstance.PutStatus.SUCCESS) {
                        throw new IllegalStateException(
                                "Txn data replay failed for table " + tableId + ": " + status);
                    }
                } catch (Exception e) {
                    throw new IllegalStateException(
                            "Failed to replay txn data record for table " + tableId, e);
                }
            }
        }
    }

    private void writeTxnCommitToWAL(Long txnId, List<TxnWALRecord> records, WALWriter walWriter) {
        if (walWriter == null) {
            log.warn("No WALWriter available, skipping TXN_COMMIT write for txn {}", txnId);
            return;
        }
        try {
            long commitTs = 0L;
            String tableId = "unknown";
            for (TxnWALRecord record : records) {
                if (record.type() == TxnWALRecord.Type.TXN_PREPARED) {
                    commitTs = record.commitTs();
                    if (record.tableId() != null) {
                        tableId = record.tableId();
                    }
                }
            }
            TxnWALRecord commitRecord = TxnWALRecord.commit(txnId, tableId, commitTs, 0L);
            byte[] encoded = TxnWALRecordCodec.encode(commitRecord);
            WALRecord walRecord =
                    new DefaultWALRecord(
                            System.nanoTime(),
                            encoded,
                            System.currentTimeMillis(),
                            -1L,
                            tableId,
                            "DATA");
            var result = walWriter.write(walRecord);
            if (result == null || result.recordsWritten() != 1 || result.recordsFailed() != 0) {
                throw new IllegalStateException(
                        "TXN_COMMIT write did not succeed for txn " + txnId);
            }
            walWriter.forceSync();
        } catch (Exception e) {
            throw new IllegalStateException("Failed to write TXN_COMMIT for txn " + txnId, e);
        }
    }

    private void restoreShardVersionTracker(
            Map<Long, List<TxnWALRecord>> committedTxns,
            Map<Long, List<TxnWALRecord>> preparedTxns,
            BiConsumer<String, Long> versionTrackerRestorer) {
        Map<String, Long> maxCommitTsByTable = new HashMap<>();
        for (List<TxnWALRecord> records : committedTxns.values()) {
            for (TxnWALRecord record : records) {
                if (record.type() == TxnWALRecord.Type.TXN_COMMIT && record.commitTs() > 0) {
                    String tableId = record.tableId() != null ? record.tableId() : "unknown";
                    maxCommitTsByTable.merge(tableId, record.commitTs(), Long::max);
                }
            }
        }
        for (List<TxnWALRecord> records : preparedTxns.values()) {
            for (TxnWALRecord record : records) {
                if (record.type() == TxnWALRecord.Type.TXN_PREPARED && record.commitTs() > 0) {
                    String tableId = record.tableId() != null ? record.tableId() : "unknown";
                    maxCommitTsByTable.merge(tableId, record.commitTs(), Long::max);
                }
            }
        }
        for (Map.Entry<String, Long> entry : maxCommitTsByTable.entrySet()) {
            try {
                versionTrackerRestorer.accept(entry.getKey(), entry.getValue());
            } catch (Exception e) {
                throw new IllegalStateException(
                        "Failed to restore ShardVersionTracker for table " + entry.getKey(), e);
            }
        }
    }

    public void recoverFromLocalLMDB(
            String localBasePath,
            String tableIdentifier,
            Supplier<Boolean> memoryAvailableChecker,
            Runnable syncFlushTrigger) {
        try {
            if (!ctx.storageManager().localDirectoryExists(localBasePath)) {
                log.warn("Local LMDB path does not exist for recovery: {}", localBasePath);
                return;
            }
        } catch (IOException e) {
            log.warn("Failed to check local LMDB path for recovery: {}", localBasePath, e);
            return;
        }

        log.info(
                "Starting local LMDB recovery from {} for table {}",
                localBasePath,
                tableIdentifier);
        try {
            List<String> instanceDirs =
                    ctx.storageManager().listInstanceDirsForTable(localBasePath, tableIdentifier);
            for (String instanceId : instanceDirs) {
                try {
                    if (metastore != null) {
                        byte[] markBytes =
                                metastore
                                        .get(
                                                io.github.rawwise.common.catalog.Keys
                                                        .flushedInstanceKey(
                                                                tableIdentifier, instanceId))
                                        .orElse(null);
                        if (markBytes != null) {
                            FlushedInstanceMark mark = FlushedInstanceMark.fromBytes(markBytes);
                            if (mark.status() == FlushedInstanceMark.FlushStatus.FLUSHED
                                    || mark.status() == FlushedInstanceMark.FlushStatus.DELETING
                                    || mark.status() == FlushedInstanceMark.FlushStatus.DELETED) {
                                log.info(
                                        "Skipping flushed instance {} (status={}), scheduling dir cleanup",
                                        instanceId,
                                        mark.status());
                                scheduleDirCleanup(
                                        Paths.get(localBasePath, tableIdentifier, instanceId));
                                continue;
                            }
                        }
                    }

                    Path instancePath = Paths.get(localBasePath, tableIdentifier, instanceId);
                    if (!Files.exists(instancePath.resolve("lock.mdb"))) {
                        log.warn(
                                "Instance {} has no lock.mdb (incomplete destroy), scheduling dir cleanup",
                                instanceId);
                        scheduleDirCleanup(instancePath);
                        continue;
                    }

                    if (memoryAvailableChecker != null && !memoryAvailableChecker.get()) {
                        if (syncFlushTrigger != null) {
                            syncFlushTrigger.run();
                        }
                        if (!memoryAvailableChecker.get()) {
                            log.error(
                                    "Still no memory after flush during local LMDB recovery. Skip loading {}",
                                    instanceId);
                            continue;
                        }
                    }
                    LmdbInstance instance =
                            new LmdbInstance(
                                    instanceId,
                                    instancePath.getParent(),
                                    ctx.instanceMappedBytes());
                    ctx.memoryTracker().accept(instance.getTotalUsageSize(), 0L);
                    ctx.instanceRegistrar()
                            .accept(instanceId, CompletableFuture.completedFuture(instanceId));

                    int writableNum = ctx.writableNumSupplier().get();
                    TableStore tableStore = ctx.tableStoreFactory().apply(tableIdentifier);

                    if (instance.readOnly()) {
                        ctx.readOnlyInstanceRegistrar().accept(tableIdentifier, instance);
                    } else if (tableStore.remainingWritable() < writableNum) {
                        ctx.writableInstanceRegistrar().accept(tableIdentifier, instance);
                    } else {
                        instance.markAsReadOnly();
                        ctx.readOnlyInstanceRegistrar().accept(tableIdentifier, instance);
                    }
                    log.info("Recovered local LMDB instance: {}", instanceId);
                } catch (Exception e) {
                    log.error("Failed to recover local LMDB instance: {}", instanceId, e);
                }
            }
        } catch (IOException e) {
            log.error("Failed to scan local LMDB for recovery: {}", localBasePath, e);
        }
    }

    private void scheduleDirCleanup(Path dir) {
        try {
            if (Files.exists(dir)) {
                Files.walk(dir)
                        .sorted(java.util.Comparator.reverseOrder())
                        .forEach(
                                p -> {
                                    try {
                                        Files.deleteIfExists(p);
                                    } catch (Exception ignored) {
                                    }
                                });
                log.info("Cleaned up instance directory: {}", dir);
            }
        } catch (IOException e) {
            log.warn("Failed to clean up instance directory: {}", dir, e);
        }
    }

    public void recoverFromRemoteWAL(
            String walHdfsDir,
            String tableIdentifier,
            Supplier<Boolean> memoryAvailableChecker,
            Runnable syncFlushTrigger) {
        log.info("Starting remote WAL recovery from {} for table {}", walHdfsDir, tableIdentifier);

        try {
            if (!ctx.storageManager().hdfsAvailable()) {
                throw new IllegalStateException("Remote WAL storage is unavailable");
            }

            if (!ctx.storageManager().hdfsExists(walHdfsDir)) {
                log.warn("WAL HDFS directory does not exist: {}", walHdfsDir);
                return;
            }

            String dataHdfsDir = walHdfsDir.replace("/wal/", "/data/").replace("/wal", "/data");
            if (ctx.storageManager().hdfsExists(dataHdfsDir)) {
                log.info("Downloading Parquet cold data from HDFS: {}", dataHdfsDir);
                ctx.storageManager().createLocalDirectories("data_recovery/" + tableIdentifier);

                List<Storage.StorageStatus> dataFiles =
                        ctx.storageManager()
                                .listHdfsFilesWithFilter(
                                        dataHdfsDir, name -> name.endsWith(".parquet"));
                for (Storage.StorageStatus file : dataFiles) {
                    try {
                        String fileName = extractFileName(file.path().location());
                        ctx.storageManager()
                                .downloadFromHdfs(
                                        dataHdfsDir + "/" + fileName,
                                        "data_recovery/" + tableIdentifier + "/" + fileName);
                        log.info("Downloaded Parquet cold data from HDFS: {}", fileName);
                    } catch (Exception e) {
                        log.error("Failed to download Parquet cold data file: {}", file.path(), e);
                    }
                }
            } else {
                log.info("No Parquet cold data directory found at HDFS: {}", dataHdfsDir);
            }

            ctx.storageManager().createLocalDirectories("wal_recovery/" + tableIdentifier);

            List<Storage.StorageStatus> walFiles =
                    ctx.storageManager()
                            .listHdfsFilesWithFilter(
                                    walHdfsDir,
                                    name -> name.endsWith(".parquet") || name.endsWith(".nwl"));

            for (Storage.StorageStatus file : walFiles) {
                String fileName = extractFileName(file.path().location());
                ctx.storageManager()
                        .downloadFromHdfs(
                                walHdfsDir + "/" + fileName,
                                "wal_recovery/" + tableIdentifier + "/" + fileName);
                log.info("Downloaded WAL segment from HDFS: {}", fileName);
            }

            String localWalDir = ctx.basePath() + "/wal_recovery/" + tableIdentifier;
            List<WALRecord> unflushedRecords = verifiedRemoteOrdinaryRecords(localWalDir);

            if (unflushedRecords.isEmpty()) {
                log.info("No unflushed records found in remote WAL for table {}", tableIdentifier);
                return;
            }

            if (unflushedRecords.stream()
                    .anyMatch(r -> "ABORT".equals(r.marker()) && r.commitId() <= 0)) {
                throw new IllegalStateException(
                        "Uncorrelated legacy WAL ABORT; manual reconciliation required");
            }
            Set<String> abortedWrites =
                    unflushedRecords.stream()
                            .filter(r -> "ABORT".equals(r.marker()))
                            .map(r -> r.uniqTableIdentifier() + ":" + r.commitId())
                            .collect(Collectors.toSet());
            Map<String, List<WALRecord>> recordsByTable =
                    unflushedRecords.stream()
                            .filter(r -> !"ABORT".equals(r.marker()))
                            .filter(
                                    r ->
                                            !abortedWrites.contains(
                                                    r.uniqTableIdentifier() + ":" + r.commitId()))
                            .filter(r -> r.value().length > 0)
                            .collect(
                                    Collectors.groupingBy(
                                            record -> {
                                                String tid =
                                                        extractTableIdFromWALRecord(record.value());
                                                return tid != null ? tid : "unknown";
                                            }));

            // Check memory availability before replaying WAL records
            if (memoryAvailableChecker != null && !memoryAvailableChecker.get()) {
                if (syncFlushTrigger != null) {
                    syncFlushTrigger.run();
                }
                if (!memoryAvailableChecker.get()) {
                    log.error(
                            "No memory available for remote WAL replay for table {}. "
                                    + "Skipping replay of {} records across {} tables.",
                            tableIdentifier,
                            unflushedRecords.size(),
                            recordsByTable.size());
                    ctx.storageManager().cleanupWALFiles("wal_recovery/" + tableIdentifier);
                    return;
                }
            }

            replayWALRecords(recordsByTable);

            ctx.storageManager().cleanupWALFiles("wal_recovery/" + tableIdentifier);
            log.info("Remote WAL recovery completed for table {}", tableIdentifier);

        } catch (Exception e) {
            throw new IllegalStateException(
                    "Remote WAL recovery failed for table " + tableIdentifier, e);
        }
    }

    public void recoverShard(
            ShardRecoveryRecord record,
            Supplier<Boolean> memoryAvailableChecker,
            Runnable syncFlushTrigger,
            Function<String, TableStore> tableStoreLookup) {
        log.info(
                "Starting shard recovery for shard {} from executor {}",
                record.shardId(),
                record.previousExecutorId());

        String currentNodeId = buildNodeId();
        String previousNodeId =
                record.previousNodeSlotId().contains(":")
                        ? record.previousNodeSlotId()
                                .substring(0, record.previousNodeSlotId().indexOf(':'))
                        : record.previousNodeSlotId();
        boolean sameNode = currentNodeId.equals(previousNodeId);

        if (sameNode && record.previousBasePath() != null && !record.previousBasePath().isBlank()) {
            Set<String> tables = record.tableIdentifiers();
            if (tables.isEmpty()) {
                tables = ctx.storageManager().discoverLocalTables(record.previousBasePath());
            }
            for (String tableIdentifier : tables) {
                recoverFromLocalLMDB(
                        record.previousBasePath(),
                        tableIdentifier,
                        memoryAvailableChecker,
                        syncFlushTrigger);
            }
        } else {
            if (record.walHdfsDir() != null && !record.walHdfsDir().isBlank()) {
                Set<String> tables = record.tableIdentifiers();
                if (tables.isEmpty()) {
                    tables = discoverRemoteWALTables(record.walHdfsDir());
                }
                for (String tableIdentifier : tables) {
                    recoverFromRemoteWAL(
                            record.walHdfsDir(),
                            tableIdentifier,
                            memoryAvailableChecker,
                            syncFlushTrigger);
                }
            } else {
                log.warn(
                        "No recovery path available for shard {} - neither same node nor HDFS WAL available",
                        record.shardId());
                if (ctx.durabilityLevel() == DurabilityLevel.PROCESS) {
                    log.warn(
                            "Durability level is PROCESS and cross-node recovery is needed for shard {}. "
                                    + "Data may be lost because WAL was not enabled. "
                                    + "Consider using NODE durability level with HDFS WAL for production deployments.",
                            record.shardId());
                }
            }
        }

        log.info("Shard recovery completed for shard {}", record.shardId());
    }

    public Set<String> discoverLocalTables(String localBasePath) {
        return ctx.storageManager().discoverLocalTables(localBasePath);
    }

    public Set<String> discoverRemoteWALTables(String walHdfsDir) {
        Set<String> tables = new java.util.HashSet<>();
        if (!ctx.storageManager().hdfsAvailable()) {
            throw new IllegalStateException("Remote WAL storage is unavailable");
        }
        try {
            if (!ctx.storageManager().hdfsExists(walHdfsDir)) {
                return tables;
            }
            for (WALRecord r : verifiedRemoteOrdinaryRecords(walHdfsDir)) {
                if (r.value().length > 0) {
                    String tid = extractTableIdFromWALRecord(r.value());
                    if (tid != null && !"unknown".equals(tid)) {
                        tables.add(tid);
                    }
                }
            }
        } catch (IOException e) {
            throw new IllegalStateException(
                    "Cannot discover remote WAL tables from " + walHdfsDir, e);
        }
        return tables;
    }

    private List<WALRecord> verifiedRemoteOrdinaryRecords(String walDir) {
        var history = readWalHistory(walDir);
        verifyInstalledTransactions(
                history.stream().filter(RecoveryManager::isTypedTransaction).toList(), List.of());
        return NwlWALReader.filterUnflushed(history).stream()
                .filter(record -> !isTypedTransaction(record))
                .toList();
    }

    private List<WALRecord> readWalHistory(String walDir) {
        try (NwlWALReader reader = createWALReader(walDir, ctx.hadoopConf())) {
            return reader.readAll();
        } catch (IOException e) {
            throw new IllegalStateException("Cannot read complete WAL history at " + walDir, e);
        }
    }

    private NwlWALReader createWALReader(String basePath, Configuration hadoopConf)
            throws IOException {
        return new NwlWALReader(basePath, hadoopConf, true);
    }

    private void replayWALRecords(Map<String, List<WALRecord>> recordsByTable) {
        int totalRecords = 0;
        int failedRecords = 0;
        int skippedRecords = 0;

        for (Map.Entry<String, List<WALRecord>> entry : recordsByTable.entrySet()) {
            String tableIdentifier = entry.getKey();
            List<WALRecord> records = entry.getValue();

            log.info("Replaying {} WAL records for table {}", records.size(), tableIdentifier);

            TableStore tableStore = ctx.tableStoreFactory().apply(tableIdentifier);
            LmdbInstance instance = ctx.currentWritableProvider().apply(tableIdentifier);
            if (instance == null) {
                // Try to create a new instance via newInstanceCreator before giving up
                if (ctx.newInstanceCreator() != null) {
                    // Check memory availability before creating a new instance
                    if (ctx.memoryAvailableChecker() != null
                            && !ctx.memoryAvailableChecker().get()) {
                        if (ctx.syncFlushTrigger() != null) {
                            ctx.syncFlushTrigger().run();
                        }
                        if (ctx.memoryAvailableChecker() != null
                                && !ctx.memoryAvailableChecker().get()) {
                            log.warn(
                                    "Cannot create new instance for table {}: memory unavailable",
                                    tableIdentifier);
                            skippedRecords += records.size();
                            continue;
                        }
                    }
                    try {
                        instance =
                                ctx.newInstanceCreator()
                                        .apply(tableIdentifier, ctx.instanceMappedBytes());
                        if (instance != null) {
                            ctx.memoryTracker().accept(instance.getTotalUsageSize(), 0L);
                            ctx.instanceRegistrar()
                                    .accept(
                                            instance.instanceId(),
                                            CompletableFuture.completedFuture(
                                                    instance.instanceId()));
                            ctx.writableInstanceRegistrar().accept(tableIdentifier, instance);
                            log.info(
                                    "Created new instance for table {} during WAL replay",
                                    tableIdentifier);
                        }
                    } catch (Exception e) {
                        log.error(
                                "Failed to create new instance for table {} during WAL replay: {}",
                                tableIdentifier,
                                e.getMessage());
                    }
                }
                if (instance == null) {
                    log.warn(
                            "Cannot replay WAL for table {}: no writable instance available and newInstanceCreator failed, skipping {} records",
                            tableIdentifier,
                            records.size());
                    skippedRecords += records.size();
                    continue;
                }
            }

            for (WALRecord record : records) {
                totalRecords++;
                try {
                    byte[] key = extractKeyFromWALRecord(record);
                    byte[] encodedValue = extractValueFromWALRecord(record.value());
                    LmdbInstance.PutStatus status = instance.put(key, encodedValue);
                    if (status != LmdbInstance.PutStatus.SUCCESS) {
                        log.warn(
                                "WAL replay put returned {} for key in table {} at seq={}",
                                status,
                                tableIdentifier,
                                record.sequence());
                    }
                } catch (Exception e) {
                    log.error(
                            "Failed to replay WAL record for table {} at seq={}: {}",
                            tableIdentifier,
                            record.sequence(),
                            e.getMessage());
                    failedRecords++;
                }
            }
        }

        if (totalRecords > 0 && (double) failedRecords / totalRecords > 0.1) {
            throw new RuntimeException(
                    "WAL replay failure rate exceeded 10%: "
                            + failedRecords
                            + "/"
                            + totalRecords
                            + " records failed. "
                            + "Aborting recovery to prevent inconsistent state.");
        }

        if (failedRecords > 0) {
            log.warn(
                    "WAL replay completed with {} failures out of {} records",
                    failedRecords,
                    totalRecords);
        }
    }

    static byte[] extractKeyFromWALRecord(WALRecord record) {
        return WALRecordCodec.extractKey(record.value());
    }

    static byte[] extractValueFromWALRecord(byte[] data) {
        return WALRecordCodec.extractValue(data);
    }

    static String extractTableIdFromWALRecord(byte[] data) {
        return WALRecordCodec.extractTableId(data);
    }

    static String parseTableIdentifier(String instanceId) {
        String rest = instanceId.substring("inst-".length());
        int last = rest.lastIndexOf('-');
        if (last <= 0) {
            return rest;
        }
        String withoutUuid = rest.substring(0, last);
        int secondLast = withoutUuid.lastIndexOf('-');
        if (secondLast <= 0) {
            return withoutUuid;
        }
        return withoutUuid.substring(0, secondLast);
    }

    private String buildNodeId() {
        try {
            return java.net.InetAddress.getLocalHost().getHostName();
        } catch (Exception e) {
            return "unknown";
        }
    }

    private String extractFileName(String path) {
        int lastSlash = path.lastIndexOf('/');
        return lastSlash >= 0 ? path.substring(lastSlash + 1) : path;
    }

    /**
     * Recover the BlockCatalog from Manifest files for a given table.
     *
     * <p>Creates a ManifestBackedBlockCatalog, reads the latest Snapshot's DataFiles, registers
     * them as ColdDataBlocks, and transfers the recovered blocks into the given TableStore. This
     * enables the read path to discover cold (Parquet/ORC) data that was flushed in previous
     * process lifetimes.
     *
     * @param snapshotManager the SnapshotManager to read manifests from
     * @param tableId the table identifier to recover blocks for
     * @param tableStore the TableStore to register recovered blocks into
     * @return the number of blocks successfully recovered
     */
    public int recoverBlockCatalogFromManifests(
            SnapshotManager snapshotManager, String tableId, TableStore tableStore) {
        log.info("Recovering block catalog from manifests for table {}", tableId);
        try {
            ManifestBackedBlockCatalog recoveryCatalog = new ManifestBackedBlockCatalog(tableId);
            int recoveredCount = recoveryCatalog.recoverFromManifests(snapshotManager, tableId);

            // Transfer recovered blocks to the TableStore's catalog
            for (DataBlock block : recoveryCatalog.currentBlocks()) {
                if (block instanceof ColdDataBlock coldBlock) {
                    tableStore.registerColdBlock(coldBlock);
                }
            }

            log.info(
                    "Block catalog recovery completed for table {}: {} blocks registered",
                    tableId,
                    recoveredCount);
            return recoveredCount;
        } catch (Exception e) {
            log.error("Failed to recover block catalog from manifests for table {}", tableId, e);
            return 0;
        }
    }

    void recoverBatchShards(TableStore table) {
        var decisionMetastore = metastore;
        if (decisionMetastore == null) return;
        try {
            DynamicMmapStoreLmdbOps.recoverBatchShards(
                    table,
                    new io.github.rawwise.engine.txn.ingest.MetastoreGlobalCommitMarkerStore(
                            decisionMetastore));
        } catch (Exception e) {
            log.warn(
                    "Could not discover batch shards for {}; leaving them for retry",
                    table.getTableIdentifier(),
                    e);
        }
    }

    public void cleanupPendingInstances(String tableIdentifier) {
        TableStore tableStore = ctx.tableStoreFactory().apply(tableIdentifier);
        if (tableStore == null) {
            log.warn(
                    "No TableStore found for table {}, skipping PENDING instance cleanup",
                    tableIdentifier);
            return;
        }

        recoverBatchShards(tableStore);

        Set<String> committedInstanceIds = new java.util.HashSet<>();
        CommitMarker commitMarker = tableStore.commitMarker();
        if (commitMarker != null) {
            List<CommitMarker.CommitRecord> commitRecords = commitMarker.scanCommitMarkers();
            for (CommitMarker.CommitRecord record : commitRecords) {
                committedInstanceIds.addAll(record.instanceIds());
                for (String instanceId : record.instanceIds()) {
                    log.info(
                            "Recovering committed instance {} from CommitMarker (txnId={})",
                            instanceId,
                            record.txnId());
                    try {
                        tableStore.recoverCommittedInstance(instanceId);
                    } catch (Exception e) {
                        log.error(
                                "Failed to recover committed instance {}: {}",
                                instanceId,
                                e.getMessage());
                    }
                }
            }
        }

        List<DataBlock> pendingBlocks = tableStore.blockCatalog().pendingBlocks();
        for (DataBlock pending : pendingBlocks) {
            if (!TableStore.isBatchShardInstance(pending.blockId())
                    && !committedInstanceIds.contains(pending.blockId())) {
                log.info(
                        "Cleaning up PENDING instance {} from previous crash, treating as uncommitted",
                        pending.blockId());
                try {
                    tableStore.rollbackPendingInstance(pending.blockId());
                } catch (Exception e) {
                    log.error(
                            "Failed to rollback PENDING instance {}: {}",
                            pending.blockId(),
                            e.getMessage());
                }
            }
        }

        if (!pendingBlocks.isEmpty()) {
            log.info(
                    "PENDING instance cleanup completed for table {}: {} total, {} recovered, {} rolled back",
                    tableIdentifier,
                    pendingBlocks.size(),
                    committedInstanceIds.size(),
                    pendingBlocks.size() - committedInstanceIds.size());
        }
    }

    public void recoverVectorIndex(boolean vectorRecoveryOnStartup) {
        if (!vectorRecoveryOnStartup) {
            log.info("Vector index recovery on startup is disabled");
            return;
        }
        log.info("Starting vector index recovery...");
        log.info(
                "Vector index recovery completed (placeholder — full implementation requires VectorIndexManager integration)");
    }

    /**
     * Builder for {@link RecoveryContext}.
     *
     * <p>Provides a fluent API for constructing RecoveryContext instances with validation of
     * required fields. Required fields are: storageManager, basePath, instanceMappedBytes,
     * tableStoreFactory, currentWritableProvider. All other fields have sensible defaults (null or
     * no-op).
     */
    public static class RecoveryContextBuilder {

        private StorageManager storageManager;
        private String basePath;
        private long instanceMappedBytes;
        private Configuration hadoopConf;
        private WALConfig walConfig;
        private DurabilityLevel durabilityLevel = DurabilityLevel.PROCESS;
        private boolean failOnError = true;
        private Supplier<Integer> writableNumSupplier = () -> 3;
        private Function<String, TableStore> tableStoreFactory;
        private BiConsumer<String, LmdbInstance> writableInstanceRegistrar = (id, inst) -> {};
        private BiConsumer<String, LmdbInstance> readOnlyInstanceRegistrar = (id, inst) -> {};
        private BiConsumer<Long, Long> memoryTracker = (used, reserved) -> {};
        private Function<String, LmdbInstance> currentWritableProvider;
        private BiConsumer<String, CompletableFuture<String>> instanceRegistrar =
                (id, future) -> {};
        private BiFunction<String, Long, LmdbInstance> newInstanceCreator;
        private Supplier<Boolean> memoryAvailableChecker;
        private Runnable syncFlushTrigger;

        private RecoveryContextBuilder() {}

        public RecoveryContextBuilder storageManager(StorageManager storageManager) {
            this.storageManager = storageManager;
            return this;
        }

        public RecoveryContextBuilder basePath(String basePath) {
            this.basePath = basePath;
            return this;
        }

        public RecoveryContextBuilder instanceMappedBytes(long instanceMappedBytes) {
            this.instanceMappedBytes = instanceMappedBytes;
            return this;
        }

        public RecoveryContextBuilder hadoopConf(Configuration hadoopConf) {
            this.hadoopConf = hadoopConf;
            return this;
        }

        public RecoveryContextBuilder walConfig(WALConfig walConfig) {
            this.walConfig = walConfig;
            return this;
        }

        public RecoveryContextBuilder durabilityLevel(DurabilityLevel durabilityLevel) {
            this.durabilityLevel = durabilityLevel;
            return this;
        }

        public RecoveryContextBuilder failOnError(boolean failOnError) {
            this.failOnError = failOnError;
            return this;
        }

        public RecoveryContextBuilder writableNumSupplier(Supplier<Integer> writableNumSupplier) {
            this.writableNumSupplier = writableNumSupplier;
            return this;
        }

        public RecoveryContextBuilder tableStoreFactory(
                Function<String, TableStore> tableStoreFactory) {
            this.tableStoreFactory = tableStoreFactory;
            return this;
        }

        public RecoveryContextBuilder writableInstanceRegistrar(
                BiConsumer<String, LmdbInstance> writableInstanceRegistrar) {
            this.writableInstanceRegistrar = writableInstanceRegistrar;
            return this;
        }

        public RecoveryContextBuilder readOnlyInstanceRegistrar(
                BiConsumer<String, LmdbInstance> readOnlyInstanceRegistrar) {
            this.readOnlyInstanceRegistrar = readOnlyInstanceRegistrar;
            return this;
        }

        public RecoveryContextBuilder memoryTracker(BiConsumer<Long, Long> memoryTracker) {
            this.memoryTracker = memoryTracker;
            return this;
        }

        public RecoveryContextBuilder currentWritableProvider(
                Function<String, LmdbInstance> currentWritableProvider) {
            this.currentWritableProvider = currentWritableProvider;
            return this;
        }

        public RecoveryContextBuilder instanceRegistrar(
                BiConsumer<String, CompletableFuture<String>> instanceRegistrar) {
            this.instanceRegistrar = instanceRegistrar;
            return this;
        }

        public RecoveryContextBuilder newInstanceCreator(
                BiFunction<String, Long, LmdbInstance> newInstanceCreator) {
            this.newInstanceCreator = newInstanceCreator;
            return this;
        }

        public RecoveryContextBuilder memoryAvailableChecker(
                Supplier<Boolean> memoryAvailableChecker) {
            this.memoryAvailableChecker = memoryAvailableChecker;
            return this;
        }

        public RecoveryContextBuilder syncFlushTrigger(Runnable syncFlushTrigger) {
            this.syncFlushTrigger = syncFlushTrigger;
            return this;
        }

        /**
         * Builds and validates the RecoveryContext.
         *
         * @return a new RecoveryContext instance
         * @throws IllegalStateException if required fields are missing
         */
        public RecoveryContext build() {
            validate();
            return new RecoveryContext(
                    storageManager,
                    basePath,
                    instanceMappedBytes,
                    hadoopConf,
                    walConfig,
                    durabilityLevel,
                    failOnError,
                    writableNumSupplier,
                    tableStoreFactory,
                    writableInstanceRegistrar,
                    readOnlyInstanceRegistrar,
                    memoryTracker,
                    currentWritableProvider,
                    instanceRegistrar,
                    newInstanceCreator,
                    memoryAvailableChecker,
                    syncFlushTrigger);
        }

        private void validate() {
            if (storageManager == null) {
                throw new IllegalStateException("storageManager is required");
            }
            if (basePath == null || basePath.isBlank()) {
                throw new IllegalStateException("basePath is required and must not be blank");
            }
            if (instanceMappedBytes <= 0) {
                throw new IllegalStateException("instanceMappedBytes must be positive");
            }
            if (tableStoreFactory == null) {
                throw new IllegalStateException("tableStoreFactory is required");
            }
            if (currentWritableProvider == null) {
                throw new IllegalStateException("currentWritableProvider is required");
            }
        }
    }
}
