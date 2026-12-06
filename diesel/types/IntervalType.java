package diesel.types;

import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/** SQL INTERVAL support with PostgreSQL-style unit parsing and canonical rendering. */
public final class IntervalType {
    public static final String TYPE_NAME = "INTERVAL";

    private static final long NANOS_PER_MICRO = 1_000L;
    private static final long NANOS_PER_MILLI = 1_000_000L;
    private static final long NANOS_PER_SECOND = 1_000_000_000L;
    private static final long NANOS_PER_MINUTE = 60L * NANOS_PER_SECOND;
    private static final long NANOS_PER_HOUR = 60L * NANOS_PER_MINUTE;
    private static final long NANOS_PER_DAY = 24L * NANOS_PER_HOUR;

    private static final Pattern PART = Pattern.compile(
            "(?i)(-?\\d+)\\s*(microseconds?|milliseconds?|seconds?|minutes?|hours?|days?|weeks?|months?|years?|us|ms|sec|s|min|h|d|w|mon|y|yr)",
            Pattern.CASE_INSENSITIVE);

    private IntervalType() {
        throw new AssertionError("No instances");
    }

    /** Months are kept separately because their length depends on the calendar date. */
    public record Interval(long months, long nanos) {
    }

    /** Parses literals such as {@code 1 day 2 hours}, {@code 30 minutes} or {@code 1 year}. */
    public static Interval parse(String text) {
        if (text == null || text.trim().isEmpty()) {
            throw new IllegalArgumentException("Empty INTERVAL literal");
        }
        String source = text.trim();
        Matcher matcher = PART.matcher(source);
        long months = 0;
        long nanos = 0;
        int consumed = 0;
        int parts = 0;
        while (matcher.find()) {
            if (!source.substring(consumed, matcher.start()).trim().isEmpty()
                    && !source.substring(consumed, matcher.start()).trim().equals(",")) {
                throw new IllegalArgumentException("Invalid INTERVAL literal: " + text);
            }
            long amount = Long.parseLong(matcher.group(1));
            nanos = Math.addExact(nanos, Math.multiplyExact(amount, nanosPer(matcher.group(2))));
            months = Math.addExact(months, Math.multiplyExact(amount, monthsPer(matcher.group(2))));
            consumed = matcher.end();
            parts++;
        }
        if (parts == 0 || !source.substring(consumed).trim().isEmpty()) {
            throw new IllegalArgumentException("Invalid INTERVAL literal: " + text);
        }
        return new Interval(months, nanos);
    }

    private static long nanosPer(String unit) {
        return switch (unit.toLowerCase(Locale.ROOT)) {
            case "microsecond", "microseconds", "us" -> NANOS_PER_MICRO;
            case "millisecond", "milliseconds", "ms" -> NANOS_PER_MILLI;
            case "second", "seconds", "sec", "s" -> NANOS_PER_SECOND;
            case "minute", "minutes", "min" -> NANOS_PER_MINUTE;
            case "hour", "hours", "h" -> NANOS_PER_HOUR;
            case "day", "days", "d" -> NANOS_PER_DAY;
            case "week", "weeks", "w" -> 7L * NANOS_PER_DAY;
            default -> 0L;
        };
    }

    private static long monthsPer(String unit) {
        return switch (unit.toLowerCase(Locale.ROOT)) {
            case "month", "months", "mon" -> 1L;
            case "year", "years", "y", "yr" -> 12L;
            default -> 0L;
        };
    }

    public static String canonical(Interval interval) {
        List<String> parts = new ArrayList<>();
        long months = interval.months();
        if (months != 0) {
            long years = months / 12;
            long restMonths = months % 12;
            if (years != 0) parts.add(word(years, "year"));
            if (restMonths != 0) parts.add(word(restMonths, "month"));
        }
        long nanos = interval.nanos();
        long[][] units = {
                {NANOS_PER_DAY, 1}, {NANOS_PER_HOUR, 0}, {NANOS_PER_MINUTE, 0},
                {NANOS_PER_SECOND, 0}, {NANOS_PER_MILLI, 0}, {NANOS_PER_MICRO, 0}, {1L, 0}
        };
        String[] names = {"day", "hour", "minute", "second", "millisecond", "microsecond", "nanosecond"};
        for (int i = 0; i < units.length; i++) {
            long amount = nanos / units[i][0];
            if (amount != 0) {
                parts.add(word(amount, names[i]));
                nanos -= amount * units[i][0];
            }
        }
        return parts.isEmpty() ? "0 seconds" : String.join(" ", parts);
    }

    private static String word(long amount, String unit) {
        return amount + " " + unit + (Math.abs(amount) == 1 ? "" : "s");
    }

    public static LocalDateTime plus(LocalDateTime timestamp, Interval interval) {
        return timestamp.plusMonths(interval.months()).plusNanos(interval.nanos());
    }

    public static Interval multiply(Interval interval, long factor) {
        return new Interval(Math.multiplyExact(interval.months(), factor),
                Math.multiplyExact(interval.nanos(), factor));
    }
}
