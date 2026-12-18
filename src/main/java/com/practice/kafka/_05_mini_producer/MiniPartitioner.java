package com.practice.kafka._05_mini_producer;

import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Mirrors Kafka's DefaultPartitioner + BuiltInPartitioner (Sticky Partitioner):
 * 1. Explicit partition on the record -> use it directly.
 * 2. Non-null key -> positive(murmur2(keyBytes)) % numPartitions (deterministic per key!).
 * 3. Null key -> Sticky partition per topic (coalesces records into 1 batch before rotating).
 */
public class MiniPartitioner {

    private final ConcurrentMap<String, AtomicInteger> stickyPartitionByTopic = new ConcurrentHashMap<>();

    public int partition(String topic,
                         Integer explicitPartition,
                         byte[] keyBytes,
                         int numPartitions) {
        if (numPartitions <= 0) {
            throw new IllegalArgumentException("numPartitions must be > 0");
        }
        if (explicitPartition != null) {
            if (explicitPartition < 0 || explicitPartition >= numPartitions) {
                throw new IllegalArgumentException(
                        "Invalid partition " + explicitPartition + " for topic " + topic
                                + " (valid range: 0.." + (numPartitions - 1) + ")");
            }
            return explicitPartition;
        }
        if (keyBytes != null) {
            return toPositive(murmur2(keyBytes)) % numPartitions;
        }
        return currentStickyPartition(topic, numPartitions);
    }

    /** Called by the accumulator when a sticky batch becomes full or closes. */
    public void onBatchCompleted(String topic, int numPartitions) {
        AtomicInteger counter = stickyPartitionByTopic.get(topic);
        if (counter != null) {
            counter.updateAndGet(p -> (p + 1) % numPartitions);
        }
    }

    private int currentStickyPartition(String topic, int numPartitions) {
        AtomicInteger counter = stickyPartitionByTopic.computeIfAbsent(
                topic, t -> new AtomicInteger(ThreadLocalRandom.current().nextInt(numPartitions)));
        return toPositive(counter.get()) % numPartitions;
    }

    private static int toPositive(int number) {
        return number & 0x7fffffff;
    }

    /**
     * Exact Murmur2 32-bit hash algorithm used by Apache Kafka's Utils.murmur2(byte[]).
     */
    public static int murmur2(final byte[] data) {
        int length = data.length;
        int seed = 0x9747b28c;
        final int m = 0x5bd1e995;
        final int r = 24;

        int h = seed ^ length;
        int length4 = length / 4;

        for (int i = 0; i < length4; i++) {
            final int i4 = i * 4;
            int k = (data[i4] & 0xff)
                    + ((data[i4 + 1] & 0xff) << 8)
                    + ((data[i4 + 2] & 0xff) << 16)
                    + ((data[i4 + 3] & 0xff) << 24);
            k *= m;
            k ^= k >>> r;
            k *= m;
            h *= m;
            h ^= k;
        }

        switch (length % 4) {
            case 3:
                h ^= (data[(length & ~3) + 2] & 0xff) << 16;
            case 2:
                h ^= (data[(length & ~3) + 1] & 0xff) << 8;
            case 1:
                h ^= data[length & ~3] & 0xff;
                h *= m;
                break;
            default:
                break;
        }

        h ^= h >>> 13;
        h *= m;
        h ^= h >>> 15;
        return h;
    }
}
