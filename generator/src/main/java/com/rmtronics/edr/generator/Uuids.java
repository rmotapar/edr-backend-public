package com.rmtronics.edr.generator;

import java.util.Random;

/**
 * Version-4 UUIDs in the exact shape the schema's regex demands: UPPERCASE hex, version
 * nibble 4, variant nibble 8/9/A/B. {@link java.util.UUID#toString()} emits lower case,
 * so handing its output straight to the wire would fail the ingest gate on every single
 * event — a 100% dead-letter rate that looks like a broker problem and is not one.
 *
 * <p>Randomness comes from a caller-supplied {@link Random} rather than
 * {@code UUID.randomUUID()} for the same reason the whole generator takes a seed: a
 * corpus you cannot regenerate byte-for-byte cannot be used to prove a detection run
 * found what it was supposed to find.
 */
final class Uuids {

    private static final char[] HEX = "0123456789ABCDEF".toCharArray();

    static String v4(Random rng) {
        return v4(rng.nextLong(), rng.nextLong());
    }

    static String v4(long high, long low) {
        long hi = (high & 0xFFFF_FFFF_FFFF_0FFFL) | 0x0000_0000_0000_4000L; // version 4
        long lo = (low & 0x3FFF_FFFF_FFFF_FFFFL) | 0x8000_0000_0000_0000L;  // variant 10xx
        char[] out = new char[36];
        int p = hex(out, 0, hi >>> 32, 8);
        out[p++] = '-';
        p = hex(out, p, (hi >>> 16) & 0xFFFFL, 4);
        out[p++] = '-';
        p = hex(out, p, hi & 0xFFFFL, 4);
        out[p++] = '-';
        p = hex(out, p, lo >>> 48, 4);
        out[p++] = '-';
        hex(out, p, lo & 0xFFFF_FFFF_FFFFL, 12);
        return new String(out);
    }

    private static int hex(char[] out, int pos, long value, int digits) {
        long v = value;
        for (int i = digits - 1; i >= 0; i--) {
            out[pos + i] = HEX[(int) (v & 0xF)];
            v >>>= 4;
        }
        return pos + digits;
    }

    /**
     * SplitMix64 finaliser. Used only to turn (seed, role, index) into a well-spread
     * stream seed: every sensor, customer and planted sequence gets an independent RNG
     * derived from the one {@code --seed}, so sharding generation across threads changes
     * the interleaving on the wire but never the content of any sensor's stream.
     */
    static long mix(long value) {
        long z = value + 0x9E37_79B9_7F4A_7C15L;
        z = (z ^ (z >>> 30)) * 0xBF58_476D_1CE4_E5B9L;
        z = (z ^ (z >>> 27)) * 0x94D0_49BB_1331_11EBL;
        return z ^ (z >>> 31);
    }

    static long derive(long seed, long role, long index) {
        return mix(mix(seed ^ role) + index);
    }

    private Uuids() {
    }
}
