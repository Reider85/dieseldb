package diesel.types;

import java.util.regex.Matcher;
import java.util.regex.Pattern;

/** SQL BIT support: bit-string literals, canonical text values and bitwise operators. */
public final class BitType {
    public static final String TYPE_NAME = "BIT";

    private static final Pattern LITERAL = Pattern.compile(
            "(?is)^\\s*(?:B\\s*'([01]*)'|'([01]*)'|([01]+))\\s*$");
    private static final Pattern BITS = Pattern.compile("[01]*");

    private BitType() {
        throw new AssertionError("No instances");
    }

    /** Parses {@code B'1010'}, {@code '1010'} or a bare {@code 1010} into canonical {@code 1010}. */
    public static String parse(String text) {
        if (text == null) {
            throw new IllegalArgumentException("Empty BIT literal");
        }
        Matcher matcher = LITERAL.matcher(text.trim());
        if (!matcher.matches()) {
            throw new IllegalArgumentException("Invalid BIT literal: " + text);
        }
        String bits = matcher.group(1);
        if (bits == null) {
            bits = matcher.group(2);
        }
        if (bits == null) {
            bits = matcher.group(3);
        }
        return canonical(bits);
    }

    public static String canonical(String bits) {
        if (bits == null || !BITS.matcher(bits).matches()) {
            throw new IllegalArgumentException("Invalid BIT value: " + bits);
        }
        return bits;
    }

    /** Renders a canonical value as a SQL bit-string literal, e.g. {@code B'1010'}. */
    public static String render(String bits) {
        return "B'" + canonical(bits) + "'";
    }

    public static String and(Object left, Object right) {
        return bitwise(left, right, (a, b) -> a == '1' && b == '1' ? '1' : '0');
    }

    public static String or(Object left, Object right) {
        return bitwise(left, right, (a, b) -> a == '1' || b == '1' ? '1' : '0');
    }

    public static String xor(Object left, Object right) {
        return bitwise(left, right, (a, b) -> a != b ? '1' : '0');
    }

    public static String not(Object value) {
        String bits = canonical(String.valueOf(value));
        StringBuilder result = new StringBuilder(bits.length());
        for (int i = 0; i < bits.length(); i++) {
            result.append(bits.charAt(i) == '1' ? '0' : '1');
        }
        return result.toString();
    }

    public static String bitwise(Object left, Object right, BitBinaryOperator operator) {
        String first = canonical(String.valueOf(left));
        String second = canonical(String.valueOf(right));
        int length = Math.max(first.length(), second.length());
        StringBuilder result = new StringBuilder(length);
        for (int i = 0; i < length; i++) {
            char a = i < first.length() ? first.charAt(i) : '0';
            char b = i < second.length() ? second.charAt(i) : '0';
            result.append(operator.apply(a, b));
        }
        return result.toString();
    }

    /** Validates a value against a declared length; BIT pads, BIT VARYING rejects longer input. */
    public static String fit(String bits, Integer width, boolean varying, String column) {
        String value = canonical(bits);
        if (width == null || width <= 0) {
            return value;
        }
        if (value.length() > width) {
            throw new IllegalArgumentException("BIT value for column " + column
                    + " exceeds declared length " + width);
        }
        if (!varying && value.length() < width) {
            return value + "0".repeat(width - value.length());
        }
        return value;
    }

    @FunctionalInterface
    public interface BitBinaryOperator {
        char apply(char left, char right);
    }
}
