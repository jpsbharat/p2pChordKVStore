package com.p2p.chord.ring;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;

public record ChordId(long value) {
    public static final int M_BITS = 32;
    public static final long RING_SIZE = 1L << M_BITS;

    public static ChordId hash(String key) {
        try {
            MessageDigest md = MessageDigest.getInstance("SHA-1");
            byte[] digest = md.digest(key.getBytes(StandardCharsets.UTF_8));
            long val = ((digest[0] & 0xFFL) << 24)
                    | ((digest[1] & 0xFFL) << 16)
                    | ((digest[2] & 0xFFL) << 8)
                    | (digest[3] & 0xFFL);
            return new ChordId(val);
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }

    public ChordId addPowerOfTwo(int exponent) {
        long offset = 1L << exponent;
        return new ChordId((this.value + offset) % RING_SIZE);
    }

    public boolean isInHalfOpen(ChordId start, ChordId end) {
        long s = start.value;
        long e = end.value;
        long x = this.value;
        if (s < e) return x > s && x <= e;
        if (s > e) return x > s || x <= e;
        return true;
    }
}
