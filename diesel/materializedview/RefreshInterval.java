package diesel.materializedview;

import java.util.Locale;

/** Parses the {@code REFRESH EVERY '...'} interval literal (prompt4 #95). */
public final class RefreshInterval {

    private RefreshInterval() {
    }

    /**
     * Converts a human-readable interval into milliseconds. Accepted units are
     * second(s), minute(s), hour(s) and day(s), with an optional space or comma.
     */
    public static long toMillis(String text) {
        if (text == null) {
            throw new IllegalArgumentException("REFRESH EVERY requires an interval literal");
        }
        String value = text.trim().toLowerCase(Locale.ROOT).replace(",", "");
        java.util.regex.Matcher matcher = java.util.regex.Pattern
                .compile("^(\\d+)\\s*(millisecond|second|minute|hour|day)s?$")
                .matcher(value);
        if (!matcher.matches()) {
            throw new IllegalArgumentException("Unsupported REFRESH EVERY interval: " + text);
        }
        long amount = Long.parseLong(matcher.group(1));
        long factor = switch (matcher.group(2)) {
            case "millisecond" -> 1L;
            case "second" -> 1_000L;
            case "minute" -> 60_000L;
            case "hour" -> 3_600_000L;
            case "day" -> 86_400_000L;
            default -> throw new IllegalArgumentException("Unsupported REFRESH EVERY interval: " + text);
        };
        if (amount <= 0 || amount > Long.MAX_VALUE / factor) {
            throw new IllegalArgumentException("Invalid REFRESH EVERY interval: " + text);
        }
        return amount * factor;
    }
}
