package diesel.types;

import java.util.UUID;
import java.util.concurrent.ThreadLocalRandom;

/** UUID helpers: RFC 4122 v4 (random) and RFC 9562 v7 (time-ordered). */
public final class UuidType {
    public static final String TYPE_NAME = "UUID";

    private static final Object V7_LOCK = new Object();
    private static long lastTimestamp = -1L;
    private static long lastRandom = 0L;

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
            long random;
            if (timestamp == lastTimestamp) {
                random = lastRandom + 1;
                if (random == 0L) {
                    timestamp = System.currentTimeMillis() & 0xFFFF_FFFF_FFFFL;
                    random = ThreadLocalRandom.current().nextLong();
                }
            } else {
                random = ThreadLocalRandom.current().nextLong();
            }
            lastTimestamp = timestamp;
            lastRandom = random;
            long mostSignificant = (timestamp << 16)
                    | (0x7L << 12)
                    | (random & 0x0FFFL);
            long leastSignificant = 0x8000_0000_0000_0000L | (random & 0x3FFF_FFFF_FFFF_FFFFL);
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
