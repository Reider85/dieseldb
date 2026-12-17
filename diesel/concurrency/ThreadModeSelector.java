package diesel.concurrency;

import diesel.ConfigLoader;

import java.util.Locale;
import java.util.Properties;

public final class ThreadModeSelector {

    public enum Mode {
        PLATFORM,
        VIRTUAL,
        HYBRID
    }

    private ThreadModeSelector() {
        throw new AssertionError("Utility class, do not instantiate");
    }

    public static Mode resolve(Properties override) {
        if (override != null) {
            String value = override.getProperty(ConfigLoader.CONCURRENCY_MODE);
            if (value != null && !value.isBlank()) {
                return fromString(value);
            }
        }
        return fromString(ConfigLoader.getConcurrencyMode());
    }

    public static Mode fromString(String value) {
        if (value == null || value.isBlank()) {
            return Mode.PLATFORM;
        }
        return switch (value.trim().toLowerCase(Locale.ROOT)) {
            case "virtual" -> Mode.VIRTUAL;
            case "hybrid" -> Mode.HYBRID;
            default -> Mode.PLATFORM;
        };
    }

    public static boolean isVirtual(Mode mode) {
        return mode == Mode.VIRTUAL || mode == Mode.HYBRID;
    }

    public static boolean cpuWorkersArePlatform() {
        return true;
    }
}
