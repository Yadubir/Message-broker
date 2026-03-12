package com.broker.core.model;

import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.zip.CRC32;

/**
 * A single broker message with binary serialization.
 *
 * This is the core data structure that flows through the entire system:
 * Producer → Network → Dispatcher → Storage → Consumer
 *
 * IMMUTABLE by design — once created, a message never changes.
 * offset is -1 when created by producers; the broker assigns the real
 * offset on append.
 */

public record Message(
        long offset,
        long timestamp,
        byte[] key,
        byte[] value,
        Map<String, String> headers) {
    /**
     * Overhead = offset(8) + timestamp(8) + keyLen(4) + valueLen(4)
     * + headerCount(4) + crc(4) = 32 bytes minimum
     */
    private static final int FIXED_OVERHEAD = 32;

    /**
     * Serialize this message to a byte array in the binary format.
     *
     * WHY ByteArrayOutputStream?
     * It auto-grows, so we don't need to pre-calculate size.
     * For V1 this is fine. In V2 we'd use a pre-allocated ByteBuffer
     * pool for zero-allocation writes.
     */

    public byte[] serialize() {
        try {
            ByteArrayOutputStream baos = new ByteArrayOutputStream(sizeBytes());
            DataOutputStream dos = new DataOutputStream(baos);

            dos.writeLong(offset);
            dos.writeLong(timestamp);

            // Key (nullable)
            if (key == null) {
                dos.writeInt(-1);
            } else {
                dos.writeInt(key.length);
                dos.write(key);
            }

            // Value
            dos.writeInt(value.length);
            dos.write(value);

            // Headers
            Map<String, String> hdrs = headers != null ? headers : Map.of();
            dos.writeInt(hdrs.size());
            for (var entry : hdrs.entrySet()) {
                byte[] hk = entry.getKey().getBytes();
                byte[] hv = entry.getValue().getBytes();
                dos.writeInt(hk.length);
                dos.write(hk);
                dos.writeInt(hv.length);
                dos.write(hv);
            }
            dos.flush();
            byte[] dataWithoutCrc = baos.toByteArray();

            // Append CRC32 of everything written so far
            CRC32 crc = new CRC32();
            crc.update(dataWithoutCrc);
            dos.writeInt((int) crc.getValue());

            dos.flush();
            return baos.toByteArray();
        } catch (IOException e) {
            // ByteArrayOutputStream never throws, but DataOutputStream declares it
            throw new UncheckedIOException(e);
        }
    }

    /**
     * Deserialize a message from raw bytes.
     * Validates CRC and throws if data is corrupted.
     */

    public static Message deserialize(byte[] data) {
        try {
            ByteBuffer buf = ByteBuffer.wrap(data);

            long offset = buf.getLong();
            long timestamp = buf.getLong();

            // key
            int keyLen = buf.getInt();
            byte[] key = null;
            if (keyLen >= 0) {
                key = new byte[keyLen];
                buf.get(key);
            }

            // value
            int valueLen = buf.getInt();
            byte[] value = new byte[valueLen];
            buf.get(value);

            // Headers
            int headerCount = buf.getInt();
            Map<String, String> headers = new LinkedHashMap();
            for (int i = 0; i < headerCount; i++) {
                int hkLen = buf.getInt();
                byte[] hk = new byte[hkLen];
                buf.get(hk);
                int hvLen = buf.getInt();
                byte[] hv = new byte[hvLen];
                buf.get(hv);
                headers.put(new String(hk), new String(hv));
            }

            // CRC validation
            int storedCrc = buf.getInt();
            CRC32 crc = new CRC32();
            crc.update(data, 0, data.length - 4);
            int computedCrc = (int) crc.getValue();

            if (storedCrc != computedCrc) {
                throw new IllegalStateException(
                        "CRC mismatch! stored=" + storedCrc + " computed=" + computedCrc);
            }

            return new Message(offset, timestamp, key, value, Collections.unmodifiableMap(headers));
        } catch (Exception e) {
            if (e instanceof IllegalStateException) {
                throw (IllegalStateException) e;
            }
            throw new IllegalArgumentException("Falied to deserialize message", e);
        }
    }

    /** Approximate size in bytes (for buffer pre-allocation). */

    public int sizeBytes() {
        int size = FIXED_OVERHEAD;
        if (key != null)
            size += key.length;
        size += value.length;
        if (headers != null) {
            for (var e : headers.entrySet()) {
                size += 8 + e.getKey().length() + e.getValue().length();
            }
        }
        return size;
    }

    /** Factory for producer-side messages (offset = -1, timestamp = now). */
    public static Message create(byte[] key, byte[] value, Map<String, String> headers) {
        return new Message(-1, System.currentTimeMillis(), key, value,
                headers != null ? headers : Map.of());
    }

    /** Return a copy with the real offset assigned by the broker. */
    public Message withOffset(long assignedOffset) {
        return new Message(assignedOffset, timestamp, key, value, headers);
    }
}
