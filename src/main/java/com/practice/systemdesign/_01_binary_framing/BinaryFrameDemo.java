package com.practice.systemdesign._01_binary_framing;

import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.zip.CRC32;

/**
 * Runnable companion to system-design/01-binary-framing-and-envelopes/THEORY.md.
 *
 * Frame layout (Big-Endian / network byte order):
 *   [2B magic=0xCAFE][1B version=1][1B flags][4B payloadLen][payload (L bytes)][4B CRC32]
 *
 * Demonstrates:
 *   1. Encoding multiple messages into a single continuous byte stream (simulating TCP)
 *   2. Streaming decode under worst-case fragmented reads (3 bytes at a time) + sticky coalesced frames
 *   3. Bit-flip corruption detection via CRC32
 *   4. Magic-byte rejection (wrong protocol connected to port)
 *   5. Max-frame-size DoS guard (rejecting absurd length headers before allocating)
 */
public class BinaryFrameDemo {

    private static final short MAGIC = (short) 0xCAFE;
    private static final byte VERSION = 1;
    private static final int HEADER_SIZE = 2 + 1 + 1 + 4; // 8 bytes
    private static final int TRAILER_SIZE = 4;            // CRC32
    private static final int MAX_FRAME_BYTES = 1024;      // DoS / OOM guard

    public static final byte FLAG_DATA = 0x00;
    public static final byte FLAG_CONTROL = 0x01;
    public static final byte FLAG_TOMBSTONE = 0x02;

    public static void main(String[] args) throws IOException {
        demo1StickyAndFragmentedTcpStream();
        System.out.println();
        demo2SecurityAndIntegrityChecks();
    }

    private static void demo1StickyAndFragmentedTcpStream() throws IOException {
        System.out.println("=== DEMO 1: Sticky & Fragmented TCP Stream Decoding ===");

        // Concatenate 3 frames back-to-back into one raw byte stream (simulating TCP coalescing)
        ByteArrayOutputStream tcpStream = new ByteArrayOutputStream();
        tcpStream.write(encode(FLAG_DATA, "order-101".getBytes(StandardCharsets.UTF_8)));
        tcpStream.write(encode(FLAG_CONTROL, "PING".getBytes(StandardCharsets.UTF_8)));
        tcpStream.write(encode(FLAG_TOMBSTONE, new byte[0])); // empty payload (e.g., delete marker)
        byte[] wireBytes = tcpStream.toByteArray();

        System.out.printf("Total wire stream: %d bytes (3 back-to-back frames)%n", wireBytes.length);

        // Simulate worst-case network: receiver gets only 3 bytes per read()!
        FrameDecoder decoder = new FrameDecoder(MAX_FRAME_BYTES);
        int chunkSize = 3;
        int readCount = 0;
        for (int pos = 0; pos < wireBytes.length; pos += chunkSize) {
            int len = Math.min(chunkSize, wireBytes.length - pos);
            readCount++;
            List<Frame> completed = decoder.feed(wireBytes, pos, len);
            for (Frame frame : completed) {
                System.out.printf("  [READ #%02d] Decoded %s%n", readCount, frame);
            }
        }
        System.out.printf("Reassembled all 3 frames cleanly across %d fragmented reads.%n", readCount);
    }

    private static void demo2SecurityAndIntegrityChecks() throws IOException {
        System.out.println("=== DEMO 2: Integrity (CRC32), Magic Bytes & Max-Length Guards ===");

        // A. Flip 1 bit inside the payload -> CRC32 must catch it!
        byte[] frame = encode(FLAG_DATA, "transfer:$1000".getBytes(StandardCharsets.UTF_8));
        frame[HEADER_SIZE + 2] ^= 0x01;
        try {
            new FrameDecoder(MAX_FRAME_BYTES).feed(frame, 0, frame.length);
            System.out.println("  ERROR: Should have rejected corrupted frame!");
        } catch (IllegalArgumentException e) {
            System.out.println("  [CRC32 CAUGHT] " + e.getMessage());
        }

        // B. Wrong protocol sends HTTP text to binary port -> Magic check rejects immediately!
        byte[] httpJunk = "GET / HTTP/1.1\r\n".getBytes(StandardCharsets.US_ASCII);
        try {
            new FrameDecoder(MAX_FRAME_BYTES).feed(httpJunk, 0, httpJunk.length);
        } catch (IllegalArgumentException e) {
            System.out.println("  [MAGIC CAUGHT] " + e.getMessage());
        }

        // C. Malicious client claims payload length = 1 GB -> Rejected BEFORE allocating!
        ByteBuffer dosHeader = ByteBuffer.allocate(HEADER_SIZE);
        dosHeader.putShort(MAGIC).put(VERSION).put(FLAG_DATA).putInt(1_000_000_000);
        try {
            new FrameDecoder(MAX_FRAME_BYTES).feed(dosHeader.array(), 0, HEADER_SIZE);
        } catch (IllegalArgumentException e) {
            System.out.println("  [OOM GUARD CAUGHT] " + e.getMessage());
        }
    }

    /** Encodes a single message into [magic][version][flags][length][payload][crc32]. */
    public static byte[] encode(byte flags, byte[] payload) throws IOException {
        if (payload.length > MAX_FRAME_BYTES) {
            throw new IllegalArgumentException("Payload exceeds max frame size: " + payload.length);
        }
        ByteArrayOutputStream out = new ByteArrayOutputStream(HEADER_SIZE + payload.length + TRAILER_SIZE);
        DataOutputStream dos = new DataOutputStream(out);
        dos.writeShort(MAGIC);
        dos.writeByte(VERSION);
        dos.writeByte(flags);
        dos.writeInt(payload.length);
        dos.write(payload);
        dos.writeInt(computeCrc32(flags, payload));
        return out.toByteArray();
    }

    private static int computeCrc32(byte flags, byte[] payload) {
        CRC32 crc = new CRC32();
        crc.update(VERSION);
        crc.update(flags);
        crc.update(payload);
        return (int) crc.getValue();
    }

    /** Stateful streaming decoder that safely handles partial AND coalesced reads. */
    public static final class FrameDecoder {
        private final int maxFrameBytes;
        private final ByteArrayOutputStream buffer = new ByteArrayOutputStream();

        public FrameDecoder(int maxFrameBytes) {
            this.maxFrameBytes = maxFrameBytes;
        }

        public List<Frame> feed(byte[] chunk, int offset, int length) {
            buffer.write(chunk, offset, length);
            List<Frame> decoded = new ArrayList<>();

            byte[] data = buffer.toByteArray();
            int cursor = 0;

            while (data.length - cursor >= HEADER_SIZE) {
                ByteBuffer header = ByteBuffer.wrap(data, cursor, HEADER_SIZE);
                short magic = header.getShort();
                if (magic != MAGIC) {
                    throw new IllegalArgumentException(
                            String.format("Invalid magic bytes: 0x%04X (expected 0x%04X)", magic, MAGIC));
                }
                byte version = header.get();
                if (version != VERSION) {
                    throw new IllegalArgumentException("Unsupported frame version: " + version);
                }
                byte flags = header.get();
                int payloadLen = header.getInt();
                if (payloadLen < 0 || payloadLen > maxFrameBytes) {
                    throw new IllegalArgumentException(
                            "Invalid payload length: " + payloadLen + " (max=" + maxFrameBytes + ")");
                }

                int totalFrameLen = HEADER_SIZE + payloadLen + TRAILER_SIZE;
                if (data.length - cursor < totalFrameLen) {
                    break; // Wait for more bytes to arrive from the TCP stream!
                }

                byte[] payload = new byte[payloadLen];
                System.arraycopy(data, cursor + HEADER_SIZE, payload, 0, payloadLen);

                int receivedCrc = ByteBuffer.wrap(data, cursor + HEADER_SIZE + payloadLen, TRAILER_SIZE).getInt();
                int expectedCrc = computeCrc32(flags, payload);
                if (receivedCrc != expectedCrc) {
                    throw new IllegalArgumentException(
                            String.format("CRC32 mismatch! received=0x%08X expected=0x%08X", receivedCrc, expectedCrc));
                }

                decoded.add(new Frame(version, flags, payload));
                cursor += totalFrameLen;
            }

            // Retain only unconsumed leftover bytes for the next feed() call
            buffer.reset();
            if (cursor < data.length) {
                buffer.write(data, cursor, data.length - cursor);
            }
            return decoded;
        }
    }

    public static final class Frame {
        public final byte version;
        public final byte flags;
        public final byte[] payload;

        public Frame(byte version, byte flags, byte[] payload) {
            this.version = version;
            this.flags = flags;
            this.payload = payload;
        }

        @Override
        public String toString() {
            String type = flags == FLAG_CONTROL ? "CONTROL" : (flags == FLAG_TOMBSTONE ? "TOMBSTONE" : "DATA");
            String body = payload.length == 0 ? "<empty>" : new String(payload, StandardCharsets.UTF_8);
            return String.format("Frame{v=%d, type=%s, len=%d, payload='%s'}",
                    version, type, payload.length, body);
        }
    }
}
