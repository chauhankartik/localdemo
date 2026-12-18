package com.practice.kafka._05_mini_producer;

import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;

/**
 * Mirrors org.apache.kafka.clients.producer.internals.ProducerBatch.
 *
 * Stores multiple serialized records for a SINGLE TopicPartition in a binary framed buffer:
 *   [4B keyLen][keyBytes][4B valLen][valBytes][8B timestamp] ...
 * where length = -1 denotes null (distinct from empty byte[0]!).
 *
 * Also keeps a list of Thunks (CompletableFuture + MiniCallback) so that when the broker
 * acknowledges the batch with a single baseOffset, EVERY caller gets its exact offset:
 *   recordOffset = baseOffset + indexInBatch.
 */
public class ProducerBatch {

    /** 4B keyLen + 4B valLen + 8B timestamp = 16 bytes framing overhead per record. */
    public static final int RECORD_OVERHEAD_BYTES = 16;

    private final MiniTopicPartition topicPartition;
    private final int maxSizeBytes;
    private final long createdAtMs;
    private final ByteArrayOutputStream buffer;
    private final DataOutputStream writer;
    private final List<Thunk> thunks = new ArrayList<>();

    private int sizeInBytes = 0;
    private boolean sealed = false;
    private String flushReason = "unknown";

    public ProducerBatch(MiniTopicPartition topicPartition, int maxSizeBytes, long createdAtMs) {
        this.topicPartition = topicPartition;
        this.maxSizeBytes = maxSizeBytes;
        this.createdAtMs = createdAtMs;
        this.buffer = new ByteArrayOutputStream(Math.min(maxSizeBytes, 4096));
        this.writer = new DataOutputStream(this.buffer);
    }

    /** Exact framed byte size required to append this record. */
    public static int estimateRecordSize(byte[] keyBytes, byte[] valueBytes) {
        int keyLen = keyBytes == null ? 0 : keyBytes.length;
        int valLen = valueBytes == null ? 0 : valueBytes.length;
        return RECORD_OVERHEAD_BYTES + keyLen + valLen;
    }

    /**
     * Attempts to append one serialized record.
     * Returns null if the batch is sealed or does not have room (caller should create a new batch).
     *
     * Note: If the batch is currently EMPTY, it accepts even an oversized record (> maxSizeBytes)
     * so single large messages can still be delivered (just like real Kafka!).
     */
    public CompletableFuture<MiniRecordMetadata> tryAppend(long timestamp,
                                                           byte[] keyBytes,
                                                           byte[] valueBytes,
                                                           MiniCallback callback) {
        int recordSize = estimateRecordSize(keyBytes, valueBytes);
        if (sealed) {
            return null;
        }
        if (!thunks.isEmpty() && sizeInBytes + recordSize > maxSizeBytes) {
            return null;
        }

        try {
            writeBytes(keyBytes);
            writeBytes(valueBytes);
            writer.writeLong(timestamp);
        } catch (IOException e) {
            throw new UncheckedIOException("Failed writing record into ProducerBatch", e);
        }

        sizeInBytes += recordSize;
        int keySize = keyBytes == null ? -1 : keyBytes.length;
        int valSize = valueBytes == null ? -1 : valueBytes.length;

        CompletableFuture<MiniRecordMetadata> future = new CompletableFuture<>();
        thunks.add(new Thunk(future, callback, keySize, valSize, timestamp));
        return future;
    }

    private void writeBytes(byte[] bytes) throws IOException {
        if (bytes == null) {
            writer.writeInt(-1);
        } else {
            writer.writeInt(bytes.length);
            writer.write(bytes);
        }
    }

    /** Marks the batch immutable before handing it to the Sender thread. */
    public void seal(String reason) {
        this.sealed = true;
        this.flushReason = reason;
    }

    /**
     * Completes all futures & callbacks in this batch once the broker returns baseOffset.
     * Runs on the Sender thread.
     */
    public void complete(long baseOffset) {
        for (int i = 0; i < thunks.size(); i++) {
            Thunk thunk = thunks.get(i);
            MiniRecordMetadata meta = new MiniRecordMetadata(
                    topicPartition.topic(),
                    topicPartition.partition(),
                    baseOffset + i,
                    thunk.keySize,
                    thunk.valSize,
                    thunk.timestamp
            );
            thunk.future.complete(meta);
            invokeCallbackSafely(thunk.callback, meta, null);
        }
    }

    /** Fails all futures & callbacks in this batch when sending fails permanently. */
    public void completeExceptionally(Exception exception) {
        for (Thunk thunk : thunks) {
            thunk.future.completeExceptionally(exception);
            invokeCallbackSafely(thunk.callback, null, exception);
        }
    }

    private static void invokeCallbackSafely(MiniCallback callback, MiniRecordMetadata meta, Exception ex) {
        if (callback == null) {
            return;
        }
        try {
            callback.onCompletion(meta, ex);
        } catch (Exception callbackError) {
            System.err.println("Uncaught exception in MiniCallback: " + callbackError.getMessage());
        }
    }

    /** Decodes raw framed bytes back into individual records (used by the simulated broker to verify framing). */
    public static List<DecodedRecord> decode(byte[] batchBytes) {
        List<DecodedRecord> decoded = new ArrayList<>();
        try (DataInputStream in = new DataInputStream(new ByteArrayInputStream(batchBytes))) {
            while (in.available() > 0) {
                byte[] key = readNullableBytes(in);
                byte[] value = readNullableBytes(in);
                long timestamp = in.readLong();
                decoded.add(new DecodedRecord(key, value, timestamp));
            }
        } catch (IOException e) {
            throw new UncheckedIOException("Failed decoding batch bytes", e);
        }
        return decoded;
    }

    private static byte[] readNullableBytes(DataInputStream in) throws IOException {
        int len = in.readInt();
        if (len < 0) {
            return null;
        }
        byte[] out = new byte[len];
        in.readFully(out);
        return out;
    }

    public byte[] toByteArray() {
        return buffer.toByteArray();
    }

    public MiniTopicPartition topicPartition() {
        return topicPartition;
    }

    public int recordCount() {
        return thunks.size();
    }

    public int sizeInBytes() {
        return sizeInBytes;
    }

    public int maxSizeBytes() {
        return maxSizeBytes;
    }

    public boolean isFull() {
        return sizeInBytes >= maxSizeBytes;
    }

    public long createdAtMs() {
        return createdAtMs;
    }

    public String flushReason() {
        return flushReason;
    }

    public boolean hasRoomFor(int recordSize) {
        return !sealed && (thunks.isEmpty() || sizeInBytes + recordSize <= maxSizeBytes);
    }

    private static final class Thunk {
        final CompletableFuture<MiniRecordMetadata> future;
        final MiniCallback callback;
        final int keySize;
        final int valSize;
        final long timestamp;

        Thunk(CompletableFuture<MiniRecordMetadata> future,
              MiniCallback callback,
              int keySize,
              int valSize,
              long timestamp) {
            this.future = future;
            this.callback = callback;
            this.keySize = keySize;
            this.valSize = valSize;
            this.timestamp = timestamp;
        }
    }

    public static final class DecodedRecord {
        public final byte[] key;
        public final byte[] value;
        public final long timestamp;

        public DecodedRecord(byte[] key, byte[] value, long timestamp) {
            this.key = key;
            this.value = value;
            this.timestamp = timestamp;
        }
    }
}
