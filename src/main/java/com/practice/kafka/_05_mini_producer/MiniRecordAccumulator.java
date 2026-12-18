package com.practice.kafka._05_mini_producer;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Mirrors org.apache.kafka.clients.producer.internals.RecordAccumulator + BufferPool.
 *
 * Key design choices:
 * 1. ConcurrentMap<MiniTopicPartition, Deque<ProducerBatch>> — exact Kafka data structure.
 * 2. Per-partition synchronized(deque) — fine-grained locking so P0 and P1 never contend.
 * 3. Memory budget (bufferMemoryBytes) — blocks callers up to maxBlockMs if full (backpressure),
 *    preventing OutOfMemoryError when the broker is slow.
 * 4. Memory is released ONLY when deallocate(batch) is called after broker ACK/failure.
 */
public class MiniRecordAccumulator {

    private final int batchSizeBytes;
    private final long lingerMs;
    private final long bufferMemoryBytes;
    private final long maxBlockMs;

    private final ConcurrentMap<MiniTopicPartition, Deque<ProducerBatch>> batches = new ConcurrentHashMap<>();

    // BufferPool-style accounting protected by memoryLock
    private final Object memoryLock = new Object();
    private long usedMemoryBytes = 0L;
    private final AtomicInteger blockedThreads = new AtomicInteger(0);

    public MiniRecordAccumulator(int batchSizeBytes,
                                 long lingerMs,
                                 long bufferMemoryBytes,
                                 long maxBlockMs) {
        if (batchSizeBytes <= 0 || bufferMemoryBytes <= 0 || lingerMs < 0 || maxBlockMs < 0) {
            throw new IllegalArgumentException("Invalid accumulator config");
        }
        this.batchSizeBytes = batchSizeBytes;
        this.lingerMs = lingerMs;
        this.bufferMemoryBytes = bufferMemoryBytes;
        this.maxBlockMs = maxBlockMs;
    }

    /**
     * Reserves memory (blocking up to maxBlockMs if buffer.memory is full),
     * then appends the serialized record to the target partition's active batch.
     */
    public AppendResult append(MiniTopicPartition tp,
                               long timestamp,
                               byte[] keyBytes,
                               byte[] valueBytes,
                               MiniCallback callback) throws InterruptedException, TimeoutException {
        int recordSize = ProducerBatch.estimateRecordSize(keyBytes, valueBytes);
        if (recordSize > bufferMemoryBytes) {
            throw new IllegalArgumentException(
                    "Record size (" + recordSize + " B) exceeds total buffer.memory (" + bufferMemoryBytes + " B)");
        }

        // 1. Reserve memory BEFORE acquiring the partition lock (avoids deadlocks!)
        allocate(recordSize);

        boolean appended = false;
        try {
            Deque<ProducerBatch> deque = batches.computeIfAbsent(tp, k -> new ArrayDeque<>());
            synchronized (deque) {
                ProducerBatch last = deque.peekLast();
                if (last != null) {
                    CompletableFuture<MiniRecordMetadata> future =
                            last.tryAppend(timestamp, keyBytes, valueBytes, callback);
                    if (future != null) {
                        appended = true;
                        boolean full = last.isFull();
                        return new AppendResult(future, full, false);
                    }
                    // Previous batch couldn't fit this record -> seal it so Sender drains immediately
                    last.seal("batch.size");
                }

                // Need a new batch (oversized records get a dedicated batch sized to the record)
                int newBatchCapacity = Math.max(batchSizeBytes, recordSize);
                ProducerBatch newBatch = new ProducerBatch(tp, newBatchCapacity, System.currentTimeMillis());
                CompletableFuture<MiniRecordMetadata> future =
                        newBatch.tryAppend(timestamp, keyBytes, valueBytes, callback);
                deque.addLast(newBatch);
                appended = true;

                boolean full = newBatch.isFull();
                return new AppendResult(future, full, true);
            }
        } finally {
            if (!appended) {
                deallocateBytes(recordSize);
            }
        }
    }

    /**
     * Drains all batches ready to send:
     * - Already sealed (a newer record didn't fit)
     * - Full (sizeInBytes >= batchSizeBytes)
     * - Multiple batches queued for the same partition (older ones are ready immediately)
     * - Expired (nowMs - createdAtMs >= lingerMs)
     * - Forced (flush() or close() in progress)
     */
    public DrainResult drain(long nowMs, boolean forceFlush) {
        List<ProducerBatch> ready = new ArrayList<>();
        long nextWakeupMs = Long.MAX_VALUE;

        for (Deque<ProducerBatch> deque : batches.values()) {
            synchronized (deque) {
                while (!deque.isEmpty()) {
                    ProducerBatch batch = deque.peekFirst();
                    long ageMs = Math.max(0L, nowMs - batch.createdAtMs());
                    boolean expired = ageMs >= lingerMs;
                    boolean backingUp = deque.size() > 1;
                    boolean full = batch.isFull();

                    if (forceFlush || full || backingUp || expired) {
                        String reason = determineReason(batch, forceFlush, full, backingUp, expired);
                        batch.seal(reason);
                        ready.add(deque.pollFirst());
                    } else {
                        long remainingMs = lingerMs - ageMs;
                        nextWakeupMs = Math.min(nextWakeupMs, remainingMs);
                        break; // Head isn't ready yet; FIFO order preserved
                    }
                }
            }
        }

        return new DrainResult(ready, nextWakeupMs == Long.MAX_VALUE ? 100L : nextWakeupMs);
    }

    /** Releases memory back to the pool once the Sender finishes sending this batch. */
    public void deallocate(ProducerBatch batch) {
        deallocateBytes(batch.sizeInBytes());
    }

    /** Returns true if there are any unsent batches still sitting in the accumulator. */
    public boolean hasUnsent() {
        for (Deque<ProducerBatch> deque : batches.values()) {
            synchronized (deque) {
                if (!deque.isEmpty()) {
                    return true;
                }
            }
        }
        return false;
    }

    public long usedMemoryBytes() {
        synchronized (memoryLock) {
            return usedMemoryBytes;
        }
    }

    public int blockedThreadCount() {
        return blockedThreads.get();
    }

    private void allocate(int bytes) throws InterruptedException, TimeoutException {
        long deadlineMs = System.currentTimeMillis() + maxBlockMs;
        synchronized (memoryLock) {
            if (usedMemoryBytes + bytes <= bufferMemoryBytes) {
                usedMemoryBytes += bytes;
                return;
            }

            blockedThreads.incrementAndGet();
            try {
                while (usedMemoryBytes + bytes > bufferMemoryBytes) {
                    long remainingMs = deadlineMs - System.currentTimeMillis();
                    if (remainingMs <= 0) {
                        throw new TimeoutException(
                                "Timed out after " + maxBlockMs + "ms waiting for " + bytes
                                        + " B in buffer.memory (used=" + usedMemoryBytes
                                        + "/" + bufferMemoryBytes + ")");
                    }
                    memoryLock.wait(remainingMs);
                }
                usedMemoryBytes += bytes;
            } finally {
                blockedThreads.decrementAndGet();
            }
        }
    }

    private void deallocateBytes(int bytes) {
        synchronized (memoryLock) {
            usedMemoryBytes = Math.max(0L, usedMemoryBytes - bytes);
            memoryLock.notifyAll();
        }
    }

    private static String determineReason(ProducerBatch batch,
                                          boolean forceFlush,
                                          boolean full,
                                          boolean backingUp,
                                          boolean expired) {
        if ("batch.size".equals(batch.flushReason())) {
            return "batch.size";
        }
        if (full) {
            return "batch.size";
        }
        if (backingUp) {
            return "batch.size";
        }
        if (forceFlush) {
            return "flush()";
        }
        if (expired) {
            return "linger.ms";
        }
        return "ready";
    }

    public static final class AppendResult {
        public final CompletableFuture<MiniRecordMetadata> future;
        public final boolean batchIsFull;
        public final boolean newBatchCreated;

        public AppendResult(CompletableFuture<MiniRecordMetadata> future,
                            boolean batchIsFull,
                            boolean newBatchCreated) {
            this.future = future;
            this.batchIsFull = batchIsFull;
            this.newBatchCreated = newBatchCreated;
        }
    }

    public static final class DrainResult {
        public final List<ProducerBatch> readyBatches;
        public final long nextWakeupDelayMs;

        public DrainResult(List<ProducerBatch> readyBatches, long nextWakeupDelayMs) {
            this.readyBatches = readyBatches;
            this.nextWakeupDelayMs = nextWakeupDelayMs;
        }
    }
}
