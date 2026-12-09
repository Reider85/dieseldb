package diesel.types;

import java.util.UUID;
import java.util.concurrent.ThreadLocalRandom;

/** UUID helpers: RFC 4122 v4 (random) and RFC 9562 v7 (time-ordered). */
public final class UuidType {
    public static final String TYPE_NAME = "UUID";

    private static final Object V7_LOCK = new Object();

    // Within one millisecond the random payload is a 74-bit monotonic counter:
    // rand_a (12 bits) is the most-significant part and rand_b (62 bits) the
    // least-significant part of the UUID string. Increments must therefore
    // advance rand_b first and carry into rand_a, otherwise a rand_a rollover
    // (0xFFF -> 0x000) would make the next UUID sort before its predecessor.
    private static final int RAND_A_MASK = 0x0FFF;
    private static final long RAND_B_MASK = 0x3FFF_FFFF_FFFF_FFFFL;

    private static long lastTimestamp = -1L;
    private static int lastRandA = 0;
    private static long lastRandB = 0L;

    private UuidType() {
        throw new AssertionError("No instances");
    }

    public static UUID randomV4() {
        return UUID.randomUUID();
    }

    /** Generates a time-ordered v7 UUID using the current wall clock. */
    public static UUID timeOrderedV7() {
        return timeOrderedV7(System.currentTimeMillis());
    }

    /** Generates a time-ordered v7 UUID for an explicit epoch-millisecond timestamp. */
    public static UUID timeOrderedV7(long epochMillis) {
        synchronized (V7_LOCK) {
            long timestamp = epochMillis & 0xFFFF_FFFF_FFFFL;
            if (timestamp == lastTimestamp) {
                if (++lastRandB > RAND_B_MASK) {
                    lastRandB = 0L;
                    if (++lastRandA > RAND_A_MASK) {
                        lastRandA = 0;
                        timestamp = (timestamp + 1) & 0xFFFF_FFFF_FFFFL;
                    }
                }
            } else {
                lastRandA = ThreadLocalRandom.current().nextInt() & RAND_A_MASK;
                lastRandB = ThreadLocalRandom.current().nextLong() & RAND_B_MASK;
            }
            lastTimestamp = timestamp;
            long mostSignificant = (timestamp << 16)
                    | (0x7L << 12)
                    | lastRandA;
            long leastSignificant = 0x8000_0000_0000_0000L | lastRandB;
            return new UUID(mostSignificant, leastSignificant);
        }
    }

    public static boolean isV4(UUID value) {
        return value != null && value.version() == 4 && value.variant() == 2;
    }

    public static boolean isV7(UUID value) {
        return value != null && value.version() == 7 && value.variant() == 2;
    }

    public static long epochMillis(UUID value) {
        if (!isV7(value)) {
            throw new IllegalArgumentException("Not a v7 UUID: " + value);
        }
        return value.getMostSignificantBits() >>> 16;
    }

    public static UUID parse(String text) {
        return text == null ? null : UUID.fromString(text.trim());
    }
}
