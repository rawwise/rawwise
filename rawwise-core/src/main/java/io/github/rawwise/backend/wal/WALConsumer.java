package io.github.rawwise.backend.wal;

import com.lmax.disruptor.EventHandler;
import com.lmax.disruptor.LifecycleAware;
import io.github.rawwise.engine.spi.FaultInjector;
import io.github.rawwise.engine.storage.writer.WriteResult;
import java.io.IOException;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.ReentrantLock;
import lombok.extern.slf4j.Slf4j;
import org.apache.hadoop.conf.Configuration;

@Slf4j
public class WALConsumer implements EventHandler<WALEvent>, LifecycleAware {
    private final WALWriter writer;
    private final AtomicLong processedCount = new AtomicLong(0);
    private final AtomicLong errorCount = new AtomicLong(0);
    private final AtomicLong consecutiveFailureCount = new AtomicLong(0);
    private volatile boolean running = false;
    private final AtomicLong lastCommittedSequence = new AtomicLong(-1);
    private volatile long lastWalPersistedSequence = -1;
    private volatile boolean hdfsUnavailable = false;
    private volatile boolean circuitBreakerOpen = false;
    private volatile Runnable onConsumerStopped;
    private volatile Runnable onCircuitBreakerOpen;
    private final AtomicBoolean started = new AtomicBoolean(false);
    private final AtomicBoolean closed = new AtomicBoolean(false);
    private boolean failed;

    private final boolean groupCommitEnabled;
    private final int batchSizeThreshold;
    private final long batchFlushIntervalMs;
    private long batchCounter;
    private long pendingSequence = -1;
    private long lastForceSyncTime = System.currentTimeMillis();
    private volatile long lastForceSyncedSequence = -1;
    private final ReentrantLock forceSyncLock = new ReentrantLock();
    // Condition waits must never reacquire a lock held across blocking writer I/O.
    private final ReentrantLock acknowledgementLock = new ReentrantLock();
    private final java.util.concurrent.locks.Condition forceSyncCondition =
            acknowledgementLock.newCondition();
    private volatile ScheduledExecutorService groupCommitFlushScheduler;
    private volatile ScheduledFuture<?> groupCommitFlushTask;
    private final FaultInjector faultInjector;

    public WALConsumer(WALConfig config, String fileFormat, Configuration hadoopConfig) {
        this(config, fileFormat, hadoopConfig, null);
    }

    public WALConsumer(
            WALConfig config,
            String fileFormat,
            Configuration hadoopConfig,
            FaultInjector faultInjector) {
        this.faultInjector = faultInjector != null ? faultInjector : FaultInjector.NOOP;
        this.groupCommitEnabled = config.groupCommitEnabled();
        this.batchSizeThreshold = config.groupCommitBatchSize();
        this.batchFlushIntervalMs = config.groupCommitFlushIntervalMs();
        if (config.isHdfsEnabled()) {
            this.writer =
                    new HdfsWALWriter(
                            config.storeId(),
                            config.executorId(),
                            config.hdfsBasePath(),
                            config.segmentSize(),
                            config.syncIntervalMs(),
                            hadoopConfig,
                            groupCommitEnabled);
        } else {
            this.writer =
                    new LocalWALWriter(
                            config.storeId(),
                            config.logDir(),
                            config.segmentSize(),
                            config.syncIntervalMs(),
                            groupCommitEnabled);
        }
    }

    @Override
    public void onEvent(WALEvent event, long sequence, boolean endOfBatch) throws Exception {
        forceSyncLock.lock();
        try {
            if (!running) {
                return;
            }
            WALRecord entry = event.getEntry();
            if (entry == null) {
                throw new IOException("Missing WAL record at sequence " + sequence);
            }
            WALRecord newEntry =
                    new DefaultWALRecord(
                            sequence,
                            entry.value(),
                            entry.timestamp(),
                            entry.commitId(),
                            entry.uniqTableIdentifier(),
                            entry.marker());
            WriteResult result = writer.write(newEntry);
            if (result == null || result.recordsWritten() != 1 || result.recordsFailed() != 0) {
                throw new IOException("WAL write did not succeed at sequence " + sequence);
            }
            faultInjector.inject(FaultInjector.InjectionPoint.DURING_HDFS_WRITE);
            faultInjector.inject(FaultInjector.InjectionPoint.DURING_WAL_FLUSH_SIGTERM);
            pendingSequence = sequence;
            batchCounter++;
            if (groupCommitEnabled) {
                if (batchCounter >= batchSizeThreshold
                        || System.currentTimeMillis() - lastForceSyncTime >= batchFlushIntervalMs) {
                    forceSyncPending();
                }
            } else if (endOfBatch) {
                forceSyncPending();
            }
            processedCount.incrementAndGet();
            event.markProcessed();
        } catch (Exception e) {
            stopAfterFailure(e);
            throw e;
        } finally {
            forceSyncLock.unlock();
        }
    }

    private void forceSyncPending() throws IOException {
        if (batchCounter == 0 || failed) {
            return;
        }
        writer.forceSync();
        faultInjector.inject(FaultInjector.InjectionPoint.DURING_WAL_FLUSH);
        lastWalPersistedSequence = pendingSequence;
        lastForceSyncedSequence = pendingSequence;
        lastCommittedSequence.set(pendingSequence);
        batchCounter = 0;
        lastForceSyncTime = System.currentTimeMillis();
        signalAcknowledgementWaiters();
    }

    private void doGroupForceSync() {
        forceSyncLock.lock();
        try {
            if (running) {
                forceSyncPending();
            }
        } catch (Exception e) {
            stopAfterFailure(e);
        } finally {
            forceSyncLock.unlock();
        }
    }

    private void stopAfterFailure(Exception error) {
        if (failed) {
            return;
        }
        failed = true;
        running = false;
        hdfsUnavailable = true;
        circuitBreakerOpen = true;
        errorCount.incrementAndGet();
        consecutiveFailureCount.incrementAndGet();
        log.error("WAL consumer stopped; unacknowledged writes require recovery", error);
        try {
            if (onConsumerStopped != null) {
                onConsumerStopped.run();
            }
            if (onCircuitBreakerOpen != null) {
                onCircuitBreakerOpen.run();
            }
        } finally {
            signalAcknowledgementWaiters();
        }
    }

    @Override
    public void onStart() {
        forceSyncLock.lock();
        try {
            if (closed.get() || failed || !started.compareAndSet(false, true)) {
                return;
            }
            running = true;
            if (groupCommitEnabled) {
                groupCommitFlushScheduler =
                        Executors.newSingleThreadScheduledExecutor(
                                r -> {
                                    Thread t = new Thread(r, "wal-group-commit-flush");
                                    t.setDaemon(true);
                                    return t;
                                });
                groupCommitFlushTask =
                        groupCommitFlushScheduler.scheduleWithFixedDelay(
                                this::doGroupForceSync,
                                batchFlushIntervalMs,
                                batchFlushIntervalMs,
                                TimeUnit.MILLISECONDS);
            }
        } finally {
            forceSyncLock.unlock();
        }
    }

    @Override
    public void onShutdown() {
        forceSyncLock.lock();
        try {
            if (!closed.compareAndSet(false, true)) {
                return;
            }
            running = false;
            if (groupCommitFlushTask != null) {
                groupCommitFlushTask.cancel(false);
            }
            if (groupCommitFlushScheduler != null) {
                groupCommitFlushScheduler.shutdown();
            }
            try {
                forceSyncPending();
            } catch (Exception e) {
                stopAfterFailure(e);
            }
            signalAcknowledgementWaiters();
            try {
                writer.close();
            } catch (Exception e) {
                log.error("Error closing WAL writer", e);
            }
        } finally {
            forceSyncLock.unlock();
        }
    }

    public long getLastCommittedSequence() {
        return lastCommittedSequence.get();
    }

    public long getLastForceSyncedSequence() {
        return lastForceSyncedSequence;
    }

    java.util.concurrent.locks.Condition getForceSyncCondition() {
        return forceSyncCondition;
    }

    ReentrantLock getForceSyncLock() {
        return acknowledgementLock;
    }

    private void signalAcknowledgementWaiters() {
        acknowledgementLock.lock();
        try {
            forceSyncCondition.signalAll();
        } finally {
            acknowledgementLock.unlock();
        }
    }

    public long getLastWalPersistedSequence() {
        return lastWalPersistedSequence;
    }

    public long getTotalSkippedWriteCount() {
        return 0;
    }

    public boolean isHdfsUnavailable() {
        return hdfsUnavailable;
    }

    public boolean isRunning() {
        return running;
    }

    public void setOnConsumerStopped(Runnable callback) {
        this.onConsumerStopped = callback;
    }

    public void setCircuitBreakerOpenCallback(Runnable callback) {
        this.onCircuitBreakerOpen = callback;
    }

    public boolean isCircuitBreakerOpen() {
        return circuitBreakerOpen;
    }

    public long getConsecutiveFailureCount() {
        return consecutiveFailureCount.get();
    }
}
