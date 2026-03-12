package com.broker.storage;

import java.io.Closeable;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.ReentrantReadWriteLock;

/**
 * A single log segment file that stores serialized messages.
 *
 * DESIGN PRINCIPLES:
 * 1. APPEND-ONLY — we never modify existing data, only add new data at the end
 * 2. SEQUENTIAL I/O — all writes are sequential, which is what disks are best
 * at
 * 3. THREAD-SAFE — uses ReadWriteLock so multiple readers don't block each
 * other,
 * but writers get exclusive access
 * 4. LENGTH-PREFIXED — each record is [4-byte length][N-byte data]
 *
 * WHY FileChannel?
 * - Direct control over fsync (unlike OutputStream)
 * - Supports positional reads (read from any offset without seeking)
 * - Foundation for zero-copy with transferTo() in future
 */

public class Segment implements Closeable {
    private final long baseOffset; // First message offset in this segment
    private final Path logPath;
    private final FileChannel channel;
    private final AtomicLong currentOffset; // Next offset to assign
    private final AtomicLong sizeBytes; // Current file size
    private final long createdAt;
    private final ReentrantReadWriteLock lock = new ReentrantReadWriteLock();

    /**
     * Opens (or creates) a segment file.
     *
     * @param dir        directory for this partition
     * @param baseOffset the first offset this segment will contain
     */

    public Segment(Path dir, long baseOffset) throws IOException {
        this.baseOffset = baseOffset;
        this.createdAt = System.currentTimeMillis();

        // Segment filename = zero-padded base offset
        // e.g., -----------------.log for offset 0
        String filename = String.format("%020d.log", baseOffset);
        this.logPath = dir.resolve(filename);

        Files.createDirectories(dir);

        // OPEN OPTIONS:
        // CREATE = create if doesn't exist
        // APPEND = all writes go to end (enforces append-only at OS level)
        this.channel = FileChannel.open(logPath,
                StandardOpenOption.CREATE,
                StandardOpenOption.READ,
                StandardOpenOption.WRITE);

        this.sizeBytes = new AtomicLong(channel.size());
        this.currentOffset = new AtomicLong(baseOffset);

        // If reopening an existing segment, recover the message count
        if (sizeBytes.get() > 0) {
            recoverOffsets();
        }
    }

    /**
     * Append a serialized message to this segment.
     * Returns the offset assigned to this message.
     *
     * FORMAT: [4-byte length][message bytes]
     *
     * WHY write lock? Only one thread can append at a time.
     * Multiple concurrent appends would interleave bytes and corrupt the file.
     */
    public long append(byte[] data) throws IOException {
        lock.writeLock().lock();
        try {
            // write length prefix + data
            ByteBuffer header = ByteBuffer.allocate(4);
            header.putInt(data.length);
            header.flip();

            ByteBuffer body = ByteBuffer.wrap(data);

            // position at the end of file
            channel.position(channel.size());
            channel.write(header);
            channel.write(body);

            long assignedOffset = currentOffset.getAndIncrement();
            sizeBytes.addAndGet(4 + data.length);

            return assignedOffset;
        } finally {
            lock.writeLock().unlock();
        }
    }

    /**
     * Read messages starting from a logical offset.
     *
     * @param startOffset first offset to read (relative to baseOffset)
     * @param maxRecords  max number of messages to return
     * @param maxBytes    max total bytes to return (soft limit)
     * @return list of serialized message byte arrays
     *
     *         WHY read lock? Multiple readers can read simultaneously without
     *         blocking each other. They only block if a writer is active.
     */
    public List<byte[]> read(long startOffset, int maxRecords, int maxBytes) throws IOException {
        lock.readLock().lock();
        try {
            List<byte[]> results = new ArrayList<>();
            int totalBytes = 0;

            // Scan from begining to find the starting offset
            long currentPos = 0;
            long offset = baseOffset;
            ByteBuffer lenBuf = ByteBuffer.allocate(4);

            while (currentPos < sizeBytes.get()) {
                // Read length prefix
                lenBuf.clear();
                int bytesRead = channel.read(lenBuf, currentPos);
                if (bytesRead < 4)
                    break;
                lenBuf.flip();
                int msgLen = lenBuf.getInt();

                // Check if we've reached the desired start offset
                if (offset >= startOffset) {
                    // Read the message body
                    ByteBuffer msgBuf = ByteBuffer.allocate(msgLen);
                    channel.read(msgBuf, currentPos + 4);
                    results.add(msgBuf.array());
                    totalBytes += msgLen;

                    // Check if we've reached the limits
                    if (results.size() >= maxRecords || totalBytes >= maxBytes) {
                        break;
                    }
                }
                currentPos += 4 + msgLen;
                offset++;
            }
            return results;
        } finally {
            lock.readLock().unlock();
        }
    }

    /**
     * Force-flush data to disk.
     *
     * WHY explicit flush? The OS page cache buffers writes.
     * Without fsync, a crash could lose the last few seconds of data.
     * We call this from the scheduled FlushTask.
     *
     * @param metadata if true, also flush file metadata (slower but safer)
     */
    public void flush(boolean metadata) throws IOException {
        channel.force(metadata);
    }

    /** Is this segment full? Used by SegmentManager to decide when to roll. */
    public boolean isFull(long maxBytes, long maxAgeMs) {
        if (sizeBytes.get() >= maxBytes)
            return true;
        if (maxAgeMs > 0) {
            return (System.currentTimeMillis() - createdAt) >= maxAgeMs;
        }
        return false;
    }

    /** Scan the file to count messages and set currentOffset. */
    private void recoverOffsets() throws IOException {
        long pos = 0;
        long count = 0;
        ByteBuffer lenBuf = ByteBuffer.allocate(4);

        while (pos < sizeBytes.get()) {
            lenBuf.clear();
            int read = channel.read(lenBuf, pos);
            if (read < 4)
                break;
            lenBuf.flip();
            int msgLen = lenBuf.getInt();
            pos += 4 + msgLen;
            count++;
        }

        currentOffset.set(baseOffset + count);
    }

    @Override
    public void close() throws IOException {
        channel.close();
    }

    /** Delete the segment file from disk. */
    public void delete() throws IOException {
        close();
        Files.deleteIfExists(logPath);
    }

    // ---- Getters ----
    public long getBaseOffset() {
        return baseOffset;
    }

    public long getNextOffset() {
        return currentOffset.get();
    }

    public long getSizeBytes() {
        return sizeBytes.get();
    }

    public long getCreatedAt() {
        return createdAt;
    }

    public Path getLogPath() {
        return logPath;
    }
}
