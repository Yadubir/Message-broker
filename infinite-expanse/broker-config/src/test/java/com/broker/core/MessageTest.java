package com.broker.core;

import org.junit.jupiter.api.Test;

import com.broker.core.model.Message;

import java.util.Map;
import static org.junit.jupiter.api.Assertions.*;

class MessageTest {

    @Test
    void serializeDeserializeRoundTrip() {
        Message original = new Message(
                42L,
                System.currentTimeMillis(),
                "order-123".getBytes(),
                "{\"amount\":99.99}".getBytes(),
                Map.of("source", "checkout"));

        byte[] bytes = original.serialize();
        Message restored = Message.deserialize(bytes);

        assertEquals(original.offset(), restored.offset());
        assertEquals(original.timestamp(), restored.timestamp());
        assertArrayEquals(original.key(), restored.key());
        assertArrayEquals(original.value(), restored.value());
        assertEquals(original.headers(), restored.headers());
    }

    @Test
    void nullKeyRoundTrip() {
        Message original = Message.create(null, "hello".getBytes(), null);
        byte[] bytes = original.serialize();
        Message restored = Message.deserialize(bytes);

        assertNull(restored.key());
        assertArrayEquals("hello".getBytes(), restored.value());
    }

    @Test
    void corruptedDataThrows() {
        Message msg = Message.create("k".getBytes(), "v".getBytes(), null);
        byte[] bytes = msg.serialize();

        // Corrupt a byte
        bytes[10] ^= 0xFF;

        assertThrows(IllegalStateException.class, () -> Message.deserialize(bytes));
    }

    @Test
    void withOffsetCreatesNewInstance() {
        Message msg = Message.create("k".getBytes(), "v".getBytes(), null);
        assertEquals(-1, msg.offset());

        Message assigned = msg.withOffset(100);
        assertEquals(100, assigned.offset());
        assertEquals(-1, msg.offset()); // original unchanged
    }
}
