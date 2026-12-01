package com.p2p.chord;

import com.p2p.chord.ring.ChordId;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ChordRingTest {
    @Test
    void testWrapAroundInterval() {
        ChordId start = new ChordId(ChordId.RING_SIZE - 10);
        ChordId end = new ChordId(10);

        assertTrue(new ChordId(ChordId.RING_SIZE - 5).isInHalfOpen(start, end));
        assertTrue(new ChordId(0).isInHalfOpen(start, end));
        assertTrue(new ChordId(10).isInHalfOpen(start, end));
        assertFalse(new ChordId(ChordId.RING_SIZE - 10).isInHalfOpen(start, end));
        assertFalse(new ChordId(20).isInHalfOpen(start, end));
    }
}
