package com.practice.systemdesign._02_leader_follower;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

/**
 * Thread-safe append-only replication log with High Watermark (HW) tracking
 * and epoch-based truncation for crash recovery.
 */
public class ReplicatedLog {

    private final List<LogEntry> entries = new ArrayList<>();
    private long highWatermark = -1L; // -1 means no entry is committed yet

    public synchronized LogEntry append(long epoch, String key, String value) {
        long nextOffset = entries.size();
        LogEntry entry = new LogEntry(nextOffset, epoch, key, value);
        entries.add(entry);
        return entry;
    }

    /** Appends replicated entries fetched from the Leader, verifying contiguous offset order. */
    public synchronized void appendReplicated(List<LogEntry> newEntries) {
        for (LogEntry entry : newEntries) {
            if (!entry.verifyChecksum()) {
                throw new IllegalStateException("Corrupt log entry checksum at offset " + entry.offset());
            }
            if (entry.offset() == entries.size()) {
                entries.add(entry);
            } else if (entry.offset() < entries.size()) {
                LogEntry existing = entries.get((int) entry.offset());
                if (existing.epoch() != entry.epoch()) {
                    throw new IllegalStateException(
                            "Log conflict at offset " + entry.offset()
                                    + ": local epoch=" + existing.epoch() + " vs leader epoch=" + entry.epoch());
                }
            } else {
                throw new IllegalStateException(
                        "Gap in replicated log! expected=" + entries.size() + " got=" + entry.offset());
            }
        }
    }

    /** Truncates uncommitted/diverged entries from offset inclusive onward. */
    public synchronized int truncateFrom(long fromOffset) {
        if (fromOffset < 0) {
            fromOffset = 0;
        }
        int removed = 0;
        while (entries.size() > fromOffset) {
            entries.remove(entries.size() - 1);
            removed++;
        }
        if (highWatermark >= entries.size()) {
            highWatermark = entries.size() - 1L;
        }
        return removed;
    }

    public synchronized List<LogEntry> readFrom(long fromOffset, int maxEntries) {
        if (fromOffset < 0 || fromOffset >= entries.size()) {
            return Collections.emptyList();
        }
        int end = (int) Math.min(entries.size(), fromOffset + maxEntries);
        return new ArrayList<>(entries.subList((int) fromOffset, end));
    }

    public synchronized LogEntry entryAt(long offset) {
        if (offset < 0 || offset >= entries.size()) {
            return null;
        }
        return entries.get((int) offset);
    }

    /** Reads the latest COMMITTED (<= highWatermark) value for a key — never exposes uncommitted writes! */
    public synchronized String readCommitted(String key) {
        long limit = Math.min(highWatermark, entries.size() - 1L);
        for (long i = limit; i >= 0; i--) {
            LogEntry entry = entries.get((int) i);
            if (entry.key().equals(key)) {
                return entry.value();
            }
        }
        return null;
    }

    /** Returns committed state visible up to highWatermark. */
    public synchronized long highWatermark() {
        return highWatermark;
    }

    public synchronized void advanceHighWatermark(long newHw) {
        long clamped = Math.min(newHw, entries.size() - 1L);
        if (clamped > highWatermark) {
            highWatermark = clamped;
        }
    }

    public synchronized long lastOffset() {
        return entries.size() - 1L;
    }

    public synchronized long nextOffset() {
        return entries.size();
    }

    public synchronized long lastEpoch() {
        return entries.isEmpty() ? 0L : entries.get(entries.size() - 1).epoch();
    }

    public synchronized long epochAt(long offset) {
        LogEntry entry = entryAt(offset);
        return entry == null ? 0L : entry.epoch();
    }

    public synchronized String snapshotSummary() {
        return "entries=" + entries + ", HW=" + highWatermark;
    }
}
