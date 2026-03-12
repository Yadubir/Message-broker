package com.broker.storage;

import org.junit.jupiter.api.*;
import java.io.IOException;
import java.nio.file.*;
import static org.junit.jupiter.api.Assertions.*;

class SegmentTest {

    private Path tempDir;
    private Segment segment;

    @BeforeEach
    void setup() throws IOException {
        tempDir = Files.createTempDirectory("segment-test");
        segment = new Segment(tempDir, 0);
    }

    @AfterEach
    void teardown() throws IOException {
        segment.close();
        // Clean up temp files
        Files.walk(tempDir)
                .sorted(java.util.Comparator.reverseOrder())
                .forEach(p -> {
                    try {
                        Files.delete(p);
                    } catch (IOException e) {
                    }
                });
    }

    @Test
    void appendAndRead() throws IOException {
        byte[] msg1 = "hello".getBytes();
        byte[] msg2 = "world".getBytes();

        long offset1 = segment.append(msg1);
        long offset2 = segment.append(msg2);

        assertEquals(0, offset1);
        assertEquals(1, offset2);

        var results = segment.read(0, 10, 1024);
        assertEquals(2, results.size());
        assertArrayEquals(msg1, results.get(0));
        assertArrayEquals(msg2, results.get(1));
    }

    @Test
    void readFromMiddleOffset() throws IOException {
        segment.append("a".getBytes());
        segment.append("b".getBytes());
        segment.append("c".getBytes());

        // Read starting from offset 1
        var results = segment.read(1, 10, 1024);
        assertEquals(2, results.size());
        assertArrayEquals("b".getBytes(), results.get(0));
        assertArrayEquals("c".getBytes(), results.get(1));
    }

    @Test
    void respectsMaxRecords() throws IOException {
        for (int i = 0; i < 10; i++) {
            segment.append(("msg-" + i).getBytes());
        }

        var results = segment.read(0, 3, Integer.MAX_VALUE);
        assertEquals(3, results.size());
    }

    @Test
    void sizeTracking() throws IOException {
        assertEquals(0, segment.getSizeBytes());
        segment.append("hello".getBytes());
        // 4 bytes length prefix + 5 bytes data = 9
        assertEquals(9, segment.getSizeBytes());
    }

    @Test
    void recoveryAfterReopen() throws IOException {
        segment.append("first".getBytes());
        segment.append("second".getBytes());
        segment.close();

        // Reopen the same segment
        Segment reopened = new Segment(tempDir, 0);
        assertEquals(2, reopened.getNextOffset());

        // Can still read
        var results = reopened.read(0, 10, 1024);
        assertEquals(2, results.size());
        reopened.close();
    }

    @Test
    void isFull() throws IOException {
        assertFalse(segment.isFull(1024, -1));
        // Write enough to exceed 10 bytes
        segment.append("0123456789".getBytes());
        assertTrue(segment.isFull(10, -1));
    }
}