package com.practice.kafka._05_mini_producer;

import java.io.Closeable;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Mirrors org.apache.kafka.clients.producer.KafkaProducer + its single background Sender thread.
 *
 * Thread safety:
 * - Multiple application threads can safely call send() concurrently.
 * - Serialization + partitioning run lock-free on the caller thread.
 * - RecordAccumulator uses fine-grained per-partition locking + BufferPool memory backpressure.
 * - One dedicated Sender daemon thread drains ready batches, sends them via BatchTransport,
 *   completes all Futures/Callbacks, and frees memory back to the accumulator.
 */
public class MiniKafkaProducer<K, V> implements Closeable {

    @FunctionalInterface
    public interface BatchTransport {
        /** Sends one sealed batch to the broker and returns its assigned baseOffset. */
        long sendBatch(ProducerBatch batch) throws Exception;
    }

    private final MiniSerializer<K> keySerializer;
    private final MiniSerializer<V> valueSerializer;
    private final MiniPartitioner partitioner;
    private final int numPartitions;
    private final MiniRecordAccumulator accumulator;
    private final BatchTransport transport;

    private final AtomicBoolean closed = new AtomicBoolean(false);
    private final AtomicInteger pendingFlushes = new AtomicInteger(0);
    private final Object senderSignal = new Object();
    private final Thread senderThread;

    // Lightweight observability counters
    private final AtomicLong totalRecordsSent = new AtomicLong(0);
    private final AtomicLong totalBatchesSent = new AtomicLong(0);
    private final AtomicLong totalBytesSent = new AtomicLong(0);

    public MiniKafkaProducer(MiniSerializer<K> keySerializer,
                             MiniSerializer<V> valueSerializer,
                             int numPartitions,
                             int batchSizeBytes,
                             long lingerMs,
                             long bufferMemoryBytes,
                             long maxBlockMs,
                             BatchTransport transport) {
        this.keySerializer = keySerializer;
        this.valueSerializer = valueSerializer;
        this.partitioner = new MiniPartitioner();
        this.numPartitions = numPartitions;
        this.accumulator = new MiniRecordAccumulator(batchSizeBytes, lingerMs, bufferMemoryBytes, maxBlockMs);
        this.transport = transport;

        this.senderThread = new Thread(this::runSenderLoop, "mini-kafka-sender");
        this.senderThread.setDaemon(true);
        this.senderThread.start();
    }

    public CompletableFuture<MiniRecordMetadata> send(MiniProducerRecord<K, V> record) {
        return send(record, null);
    }

    public CompletableFuture<MiniRecordMetadata> send(MiniProducerRecord<K, V> record, MiniCallback callback) {
        if (closed.get()) {
            throw new IllegalStateException("Cannot send on a closed MiniKafkaProducer");
        }

        // Step 1: Serialize on caller thread (lock-free!)
        byte[] keyBytes = keySerializer.serialize(record.topic(), record.key());
        byte[] valueBytes = valueSerializer.serialize(record.topic(), record.value());

        // Step 2: Partition selection (explicit -> murmur2(key) -> sticky partitioner for null keys)
        int partition = partitioner.partition(record.topic(), record.partition(), keyBytes, numPartitions);
        MiniTopicPartition tp = new MiniTopicPartition(record.topic(), partition);

        // Step 3: Append into RecordAccumulator (handles BufferPool backpressure)
        try {
            MiniRecordAccumulator.AppendResult result =
                    accumulator.append(tp, record.timestamp(), keyBytes, valueBytes, callback);

            // Rotate sticky partition once a batch fills up (matches Kafka's Sticky Partitioner)
            if (keyBytes == null && result.batchIsFull) {
                partitioner.onBatchCompleted(record.topic(), numPartitions);
            }

            // Wake Sender immediately if batch is full or a new batch was started
            if (result.batchIsFull || result.newBatchCreated) {
                wakeupSender();
            }
            return result.future;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            CompletableFuture<MiniRecordMetadata> failed = new CompletableFuture<>();
            failed.completeExceptionally(e);
            if (callback != null) {
                callback.onCompletion(null, e);
            }
            return failed;
        } catch (TimeoutException e) {
            CompletableFuture<MiniRecordMetadata> failed = new CompletableFuture<>();
            failed.completeExceptionally(e);
            if (callback != null) {
                callback.onCompletion(null, e);
            }
            return failed;
        }
    }

    /** Forces all currently accumulated batches to be sent and waits until they complete. */
    public void flush() {
        pendingFlushes.incrementAndGet();
        try {
            wakeupSender();
            synchronized (senderSignal) {
                while (accumulator.hasUnsent() || inFlightBatches > 0) {
                    try {
                        senderSignal.wait(20);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        return;
                    }
                }
            }
        } finally {
            pendingFlushes.decrementAndGet();
        }
    }

    @Override
    public void close() {
        if (!closed.compareAndSet(false, true)) {
            return;
        }
        wakeupSender();
        try {
            senderThread.join(10_000);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private volatile int inFlightBatches = 0;

    private void runSenderLoop() {
        while (!closed.get() || accumulator.hasUnsent()) {
            boolean forceFlush = closed.get() || pendingFlushes.get() > 0;
            MiniRecordAccumulator.DrainResult drain =
                    accumulator.drain(System.currentTimeMillis(), forceFlush);

            List<ProducerBatch> ready = drain.readyBatches;
            if (ready.isEmpty()) {
                synchronized (senderSignal) {
                    if (inFlightBatches == 0 && !accumulator.hasUnsent()) {
                        senderSignal.notifyAll();
                    }
                    if (!closed.get() && pendingFlushes.get() == 0) {
                        try {
                            senderSignal.wait(Math.max(1L, Math.min(drain.nextWakeupDelayMs, 50L)));
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                            break;
                        }
                    }
                }
                continue;
            }

            for (ProducerBatch batch : ready) {
                inFlightBatches++;
                try {
                    long baseOffset = transport.sendBatch(batch);
                    totalBatchesSent.incrementAndGet();
                    totalRecordsSent.addAndGet(batch.recordCount());
                    totalBytesSent.addAndGet(batch.sizeInBytes());
                    batch.complete(baseOffset);
                } catch (Exception ex) {
                    batch.completeExceptionally(ex);
                } finally {
                    // Crucial: release BufferPool memory ONLY AFTER broker responds!
                    accumulator.deallocate(batch);
                    inFlightBatches--;
                    synchronized (senderSignal) {
                        if (inFlightBatches == 0 && !accumulator.hasUnsent()) {
                            senderSignal.notifyAll();
                        }
                    }
                }
            }
        }
        synchronized (senderSignal) {
            senderSignal.notifyAll();
        }
    }

    private void wakeupSender() {
        synchronized (senderSignal) {
            senderSignal.notifyAll();
        }
    }

    public long totalRecordsSent() {
        return totalRecordsSent.get();
    }

    public long totalBatchesSent() {
        return totalBatchesSent.get();
    }

    public long totalBytesSent() {
        return totalBytesSent.get();
    }

    public long currentBufferedBytes() {
        return accumulator.usedMemoryBytes();
    }
}
