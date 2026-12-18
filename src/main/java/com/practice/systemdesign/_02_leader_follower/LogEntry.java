package com.practice.systemdesign._02_leader_follower;

import java.nio.charset.StandardCharsets;
import java.util.zip.CRC32;

/**
 * Immutable Write-Ahead Log (WAL) entry replicated across Leader and Followers.
 *
 * Every entry carries:
 * - offset: strictly increasing position inside the log (0, 1, 2, ...)
 * - epoch:  leader generation (fencing token) that produced this entry
 * - crc32:  integrity checksum (detects corrupt/partial writes)
 */
public final class LogEntry {

    private final long offset;
    private final long epoch;
    private final String key;
    private final String value;
    private final int crc32;

    public LogEntry(long offset, long epoch, String key, String value) {
        this.offset = offset;
        this.epoch = epoch;
        this.key = key;
        this.value = value;
        this.crc32 = computeCrc(offset, epoch, key, value);
    }

    public boolean verifyChecksum() {
        return this.crc32 == computeCrc(offset, epoch, key, value);
    }

    private static int computeCrc(long offset, long epoch, String key, String value) {
        CRC32 crc = new CRC32();
        crc.update((offset + "|" + epoch + "|" + key + "|" + value).getBytes(StandardCharsets.UTF_8));
        return (int) crc.getValue();
    }

    public long offset() {
        return offset;
    }

    public long epoch() {
        return epoch;
    }

    public String key() {
        return key;
    }

    public String value() {
        return value;
    }

    public int crc32() {
        return crc32;
    }

    @Override
    public String toString() {
        return String.format("[off=%d, e=%d, %s=%s]", offset, epoch, key, value);
    }
}
