package com.practice.kafka._05_mini_producer;

import com.practice.kafka._04_reliability_and_json.OrderEvent;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Runnable walkthrough of our MiniKafkaProducer (zero Docker needed to run this demo!).
 *
 * Demonstrates 4 real Kafka producer internals:
 *   1. Keyed JSON serialization + murmur2 partitioning + coalescing via linger.ms
 *   2. Immediate flush when batch.size fills up (before linger.ms expires!)
 *   3. Binary frame round-trip decoding on the broker side (verifying null vs empty keys)
 *   4. Multi-threaded BufferPool backpressure when buffer.memory is tight & broker is slow
 */
public class MiniProducerDemo {

    public static void main(String[] args) throws Exception {
        demo1SerializationBatchingAndLinger();
        System.out.println();
        demo2NullKeyStickyAndBackpressure();
    }

    private static void demo1SerializationBatchingAndLinger() {
        System.out.println("=== DEMO 1: JSON Serialization + Keyed Partitioning + batch.size vs linger.ms ===");
        SimulatedBroker broker = new SimulatedBroker(0L); // fast broker

        int numPartitions = 3;
        int batchSizeBytes = 250; // small batch so we can watch batch.size triggers easily!
        long lingerMs = 120;      // waits up to 120ms to coalesce sparse records
        long bufferMemory = 16 * 1024;

        try (MiniKafkaProducer<String, OrderEvent> producer = new MiniKafkaProducer<>(
                MiniSerializer.stringSerializer(),
                MiniSerializer.jsonSerializer(),
                numPartitions,
                batchSizeBytes,
                lingerMs,
                bufferMemory,
                2000L,
                broker::receiveBatch)) {

            // Burst 5 orders — CUST-1's events all hash to the same partition via murmur2,
            // and because batch.size=250 B, the first batch triggers BEFORE linger.ms!
            OrderEvent[] orders = {
                    new OrderEvent("ORD-1", "CUST-1", 10.0, "CREATED", 1000L),
                    new OrderEvent("ORD-2", "CUST-1", 20.0, "PAID", 1001L),
                    new OrderEvent("ORD-3", "CUST-1", 30.0, "SHIPPED", 1002L),
                    new OrderEvent("ORD-4", "CUST-2", 45.5, "CREATED", 1003L),
                    new OrderEvent("ORD-5", "CUST-3", 99.9, "CREATED", 1004L)
            };

            for (OrderEvent order : orders) {
                producer.send(new MiniProducerRecord<>("orders-events", order.getCustomerId(), order),
                        (meta, ex) -> {
                            if (ex != null) {
                                System.err.println("Callback error: " + ex.getMessage());
                            } else {
                                System.out.printf("  [ACK] %s -> %s%n", order.getOrderId(), meta);
                            }
                        });
            }

            // Wait longer than lingerMs so partial batches flush via timer (not forced flush!)
            sleepQuietly(250);

            System.out.printf("Summary: sent %d records in %d batches (%d framed bytes total)%n",
                    producer.totalRecordsSent(), producer.totalBatchesSent(), producer.totalBytesSent());
        }
    }

    private static void demo2NullKeyStickyAndBackpressure() throws Exception {
        System.out.println("=== DEMO 2: Sticky Partitioner (null keys) + Memory Backpressure ===");
        SimulatedBroker slowBroker = new SimulatedBroker(40L); // simulate 40ms network RTT

        int numPartitions = 3;
        int batchSizeBytes = 120;
        long lingerMs = 50;
        // Intentionally tiny buffer.memory (180 B) to force real producer backpressure across threads!
        long bufferMemory = 180;

        try (MiniKafkaProducer<String, String> producer = new MiniKafkaProducer<>(
                MiniSerializer.stringSerializer(),
                MiniSerializer.stringSerializer(),
                numPartitions,
                batchSizeBytes,
                lingerMs,
                bufferMemory,
                2000L,
                slowBroker::receiveBatch)) {

            ExecutorService callers = Executors.newFixedThreadPool(4);
            AtomicInteger completed = new AtomicInteger(0);
            CompletableFuture<?>[] futures = new CompletableFuture[6];

            for (int i = 0; i < 6; i++) {
                final int idx = i;
                // Mix null key and "" empty key to prove binary framing preserves the distinction!
                final String key = (idx == 0) ? null : (idx == 1 ? "" : null);
                final String payload = "msg-" + idx + "-payload-1234567890";
                futures[i] = CompletableFuture.runAsync(() -> {
                    long start = System.currentTimeMillis();
                    producer.send(new MiniProducerRecord<>("sticky-topic", key, payload))
                            .whenComplete((meta, ex) -> {
                                if (ex == null) {
                                    completed.incrementAndGet();
                                } else {
                                    System.err.println("Failed: " + ex.getMessage());
                                }
                            });
                    long elapsed = System.currentTimeMillis() - start;
                    if (elapsed > 5) {
                        System.out.printf("  [BACKPRESSURE] caller thread blocked %dms waiting for buffer.memory%n",
                                elapsed);
                    }
                }, callers);
            }

            CompletableFuture.allOf(futures).get(10, TimeUnit.SECONDS);
            producer.flush();
            callers.shutdown();

            System.out.printf("Summary: completed=%d/6 records in %d batches | remaining buffered bytes=%d%n",
                    completed.get(), producer.totalBatchesSent(), producer.currentBufferedBytes());
        }
    }

    private static void sleepQuietly(long ms) {
        try {
            Thread.sleep(ms);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    /**
     * In-memory broker stand-in that decodes the raw framed byte[] sent by Sender,
     * assigns sequential per-partition offsets, and logs each flushed batch with its trigger reason.
     */
    private static final class SimulatedBroker {
        private final ConcurrentMap<MiniTopicPartition, AtomicLong> offsets = new ConcurrentHashMap<>();
        private final long simulatedLatencyMs;

        SimulatedBroker(long simulatedLatencyMs) {
            this.simulatedLatencyMs = simulatedLatencyMs;
        }

        long receiveBatch(ProducerBatch batch) {
            if (simulatedLatencyMs > 0) {
                sleepQuietly(simulatedLatencyMs);
            }

            byte[] wireBytes = batch.toByteArray();
            List<ProducerBatch.DecodedRecord> decoded = ProducerBatch.decode(wireBytes);

            AtomicLong nextOffset = offsets.computeIfAbsent(batch.topicPartition(), k -> new AtomicLong(0));
            long baseOffset = nextOffset.getAndAdd(decoded.size());

            System.out.printf("[BROKER] %s | reason=%-10s | records=%d | bytes=%d | baseOffset=%d%n",
                    batch.topicPartition(), batch.flushReason(), decoded.size(), wireBytes.length, baseOffset);

            for (int i = 0; i < decoded.size(); i++) {
                ProducerBatch.DecodedRecord r = decoded.get(i);
                String keyStr = r.key == null ? "<null>" : ("\"" + new String(r.key, StandardCharsets.UTF_8) + "\"");
                String valStr = r.value == null ? "<tombstone>" : new String(r.value, StandardCharsets.UTF_8);
                System.out.printf("         off=%d key=%s val=%s%n", baseOffset + i, keyStr, valStr);
            }
            return baseOffset;
        }
    }
}
