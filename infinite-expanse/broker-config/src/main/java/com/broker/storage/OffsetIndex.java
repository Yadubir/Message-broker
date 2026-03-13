package com.broker.storage;

import java.io.Closeable;
import java.io.IOException;
import java.nio.MappedByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;

/**
 * Sparse index: maps message offset → byte position in the .log file.
 *
 * STORED AS: pairs of (long offset, int position) = 12 bytes per entry.
 *
 * WHY MEMORY-MAPPED?
 * MappedByteBuffer maps the file directly into the process's virtual address
 * space. Reads become simple memory accesses — no system calls, no copies.
 * The OS page cache handles everything. This is how Kafka achieves its
 * index lookup performance.
 *
 * TRADEOFF: The index file has a fixed max size (pre-allocated).
 * This wastes some disk space but avoids remapping on every entry.
 */
public class OffsetIndex implements Closeable {
    private static final int ENTRY_SIZE = 12; // 8 bytes offset + 4 bytes position
    private static final int DEFAULT_MAX_ENTRIES = 100_000; // ~1.2 MB

    private final Path indexPath;
    private final FileChannel channel;
    private final MappedByteBuffer mmap;
    private int entries;
    private final int maxEntries;

    public OffsetIndex(Path dir, long baseOffset) throws IOException {
        this(dir, baseOffset, DEFAULT_MAX_ENTRIES);
    }

    public OffsetIndex(Path dir, long baseOffset, int maxEntries) throws IOException {
        this.maxEntries = maxEntries;
        String filename = String.format("%020d.index", baseOffset);
        this.indexPath = dir.resolve(filename);

        Files.createDirectories(dir);
        this.channel = FileChannel.open(indexPath,
                StandardOpenOption.CREATE,
                StandardOpenOption.READ,
                StandardOpenOption.WRITE);

        // Preallocate the file
        long fileSize = (long) maxEntries * ENTRY_SIZE;
        this.mmap = channel.map(FileChannel.MapMode.READ_WRITE, 0, fileSize);

        // Count existing entries (for recovery)
        this.entries = 0;
        while (entries < maxEntries) {
            // An entry with offset=0 and pos=0 at index>0 means "unused"
            int pos = entries * ENTRY_SIZE;
            long storedOffSet = mmap.getLong(pos);
            int storedPosition = mmap.getInt(pos + 8);
            if (entries > 0 && storedOffSet == 0 && storedPosition == 0) {
                break;
            }
            if (entries == 0 && storedOffSet == 0 && storedPosition == 0 && channel.size() <= ENTRY_SIZE) {
                break;
            }
            entries++;
        }
    }

    /**
     * Add an index entry.
     *
     * @param offset   the logical message offset
     * @param position the byte position in the .log file
     */
    public void addEntry(long offset, int position) {
        if (entries >= maxEntries)
            return; // index full, skip silently;

        int pos = entries * ENTRY_SIZE;
        mmap.putLong(pos, offset);
        mmap.putInt(pos + 8, position);
        entries++;
    }

    /**
     * Find the byte position for a target offset using BINARY SEARCH.
     *
     * Returns the position of the largest offset ≤ targetOffset.
     * Returns -1 if no entry exists.
     *
     * WHY BINARY SEARCH?
     * Entries are always added in order, so the index is sorted.
     * Binary search on sorted data = O(log n). With 100K entries,
     * that's at most 17 comparisons.
     */
    public int lookup(long targetOffset) {
        if (entries == 0)
            return -1;
        int lo = 0, hi = entries - 1;
        int result = -1;

        while (lo <= hi) {
            int mid = (lo + hi) >>> 1;
            long midOffset = mmap.getLong(mid * ENTRY_SIZE);

            if (midOffset <= targetOffset) {
                result = mmap.getInt(mid * ENTRY_SIZE + 8);
                lo = mid + 1;
            } else {
                hi = mid - 1;
            }
        }
        return result;
    }

    /** Number of entries in this index. */
    public int size() {
        return entries;
    }

    /** Flush changes to disk. */
    public void flush() {
        mmap.force();
    }

    @Override
    public void close() throws IOException {
        mmap.force();
        if (channel != null) {
            channel.close();
        }
    }
}
