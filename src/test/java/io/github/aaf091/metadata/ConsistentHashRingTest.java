package io.github.aaf091.metadata;

import static org.junit.jupiter.api.Assertions.*;

import org.junit.jupiter.api.Test;

class ConsistentHashRingTest {

    @Test
    void emptyRingThrows() {
        assertThrows(IllegalStateException.class, () -> new ConsistentHashRing(8).shardFor("x"));
    }

    @Test
    void singleShardOwnsEverything() {
        var ring = new ConsistentHashRing(8);
        ring.add("a");
        for (int i = 0; i < 100; i++) assertEquals("a", ring.shardFor("k" + i));
    }

    @Test
    void removeThenReAddRestoresRouting() {
        var ring = new ConsistentHashRing(32);
        ring.add("a");
        ring.add("b");
        ring.add("c");
        String[] before = new String[500];
        for (int i = 0; i < 500; i++) before[i] = ring.shardFor("k" + i);
        ring.remove("b");
        for (int i = 0; i < 500; i++) assertNotEquals("b", ring.shardFor("k" + i));
        ring.add("b");
        for (int i = 0; i < 500; i++) assertEquals(before[i], ring.shardFor("k" + i));
    }

    @Test
    void hashIsStable() {
        // Pinned so an accidental change to the hash (which would reshuffle all data) fails loudly.
        assertEquals(8501022643851424773L, ConsistentHashRing.hash("photos\u0000a.jpg"));
        assertNotEquals(ConsistentHashRing.hash("a"), ConsistentHashRing.hash("b"));
    }

    @Test
    void rejectsZeroVirtualNodes() {
        assertThrows(IllegalArgumentException.class, () -> new ConsistentHashRing(0));
    }
}
