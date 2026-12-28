package diesel.types;

import java.math.BigInteger;
import java.net.InetAddress;
import java.net.UnknownHostException;
import java.util.regex.Pattern;

/** SQL INET support: IPv4/IPv6 literals, CIDR prefixes and containment operators. */
public final class InetType {
    public static final String TYPE_NAME = "INET";
    private static final String INVALID_LITERAL_PREFIX = "Invalid INET literal: ";

    private static final Pattern IPV4 = Pattern.compile("(\\d{1,3})\\.(\\d{1,3})\\.(\\d{1,3})\\.(\\d{1,3})");
    private static final Pattern IPV6_CHARS = Pattern.compile("[0-9a-fA-F:.]+");
    private static final BigInteger IPV4_MAPPED_BASE = BigInteger.valueOf(0xffffL).shiftLeft(32);
    private static final BigInteger MASK_128 = BigInteger.ONE.shiftLeft(128).subtract(BigInteger.ONE);

    private InetType() {
        throw new AssertionError("No instances");
    }

    /** A 128-bit address with its (absolute) prefix length; bare addresses use /32 or /128. */
    public record Address(BigInteger value, int prefix, boolean ipv4, boolean hasPrefix) {
    }

    public static Address parse(String text) {
        if (text == null) {
            throw new IllegalArgumentException("Empty INET literal");
        }
        String source = unquote(text.trim());
        if (source.isEmpty()) {
            throw new IllegalArgumentException("Empty INET literal");
        }
        int slash = source.indexOf('/');
        String addressText = slash < 0 ? source : source.substring(0, slash).trim();
        String prefixText = slash < 0 ? null : source.substring(slash + 1).trim();
        if (source.indexOf('/', slash + 1) >= 0 || addressText.isEmpty()
                || (prefixText != null && prefixText.isEmpty())) {
            throw new IllegalArgumentException(INVALID_LITERAL_PREFIX + text);
        }
        boolean ipv4 = addressText.indexOf(':') < 0;
        validateAddressSyntax(addressText, ipv4, text);
        byte[] bytes;
        try {
            bytes = InetAddress.getByName(addressText).getAddress();
        } catch (UnknownHostException e) {
            throw new IllegalArgumentException(INVALID_LITERAL_PREFIX + text, e);
        }
        boolean isIpv4 = ipv4 || bytes.length == 4;
        BigInteger value = toBits(bytes, isIpv4);
        if (prefixText == null) {
            return new Address(value, 128, isIpv4, false);
        }
        int prefix = parsePrefix(prefixText, isIpv4, text);
        return new Address(mask(value, prefix), prefix, isIpv4, true);
    }

    private static String unquote(String source) {
        if (source.length() >= 2 && source.charAt(0) == '\'' && source.charAt(source.length() - 1) == '\'') {
            return source.substring(1, source.length() - 1).replace("''", "'").trim();
        }
        return source;
    }

    private static void validateAddressSyntax(String addressText, boolean ipv4, String text) {
        if (ipv4) {
            java.util.regex.Matcher matcher = IPV4.matcher(addressText);
            if (!matcher.matches()) {
                throw new IllegalArgumentException(INVALID_LITERAL_PREFIX + text);
            }
            for (int i = 1; i <= 4; i++) {
                if (Integer.parseInt(matcher.group(i)) > 255) {
                    throw new IllegalArgumentException(INVALID_LITERAL_PREFIX + text);
                }
            }
        } else if (!IPV6_CHARS.matcher(addressText).matches()) {
            throw new IllegalArgumentException(INVALID_LITERAL_PREFIX + text);
        }
    }

    private static int parsePrefix(String prefixText, boolean isIpv4, String text) {
        int declared;
        try {
            declared = Integer.parseInt(prefixText);
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("Invalid INET prefix: " + text, e);
        }
        int max = isIpv4 ? 32 : 128;
        if (declared < 0 || declared > max) {
            throw new IllegalArgumentException("Invalid INET prefix: " + text);
        }
        return isIpv4 ? 96 + declared : declared;
    }

    private static BigInteger toBits(byte[] bytes, boolean ipv4) {
        BigInteger raw = new BigInteger(1, bytes);
        return ipv4 ? IPV4_MAPPED_BASE.or(raw) : raw;
    }

    private static BigInteger mask(BigInteger value, int prefix) {
        return value.and(MASK_128.shiftLeft(128 - prefix));
    }

    public static String canonical(String text) {
        return render(parse(text));
    }

    public static String canonical(Object value) {
        if (value instanceof Address address) {
            return render(address);
        }
        return value == null ? null : canonical(String.valueOf(value));
    }

    public static String render(Address address) {
        String text;
        if (address.ipv4()) {
            long raw = address.value().longValue() & 0xffffffffL;
            text = ((raw >>> 24) & 0xff) + "." + ((raw >>> 16) & 0xff)
                    + "." + ((raw >>> 8) & 0xff) + "." + (raw & 0xff);
        } else {
            text = renderIpv6(address.value());
        }
        if (!address.hasPrefix()) {
            return text;
        }
        int prefix = address.ipv4() ? address.prefix() - 96 : address.prefix();
        return text + "/" + prefix;
    }

    private record ZeroRun(int start, int length) {
    }

    private static String renderIpv6(BigInteger value) {
        String hex = value.toString(16);
        hex = "0".repeat(Math.max(0, 32 - hex.length())) + hex;
        int[] groups = new int[8];
        for (int i = 0; i < 8; i++) {
            groups[i] = Integer.parseInt(hex.substring(i * 4, i * 4 + 4), 16);
        }
        ZeroRun zeroRun = longestZeroRun(groups);
        StringBuilder result = new StringBuilder();
        int i = 0;
        while (i < 8) {
            if (i == zeroRun.start()) {
                result.append("::");
                i += zeroRun.length();
                continue;
            }
            if (result.length() > 0 && result.charAt(result.length() - 1) != ':') {
                result.append(':');
            }
            result.append(Integer.toHexString(groups[i]));
            i++;
        }
        return result.toString();
    }

    private static ZeroRun longestZeroRun(int[] groups) {
        int bestStart = -1;
        int bestLength = 0;
        int runStart = -1;
        int runLength = 0;
        for (int i = 0; i < 8; i++) {
            if (groups[i] == 0) {
                if (runStart < 0) {
                    runStart = i;
                    runLength = 1;
                } else {
                    runLength++;
                }
                if (runLength > bestLength) {
                    bestStart = runStart;
                    bestLength = runLength;
                }
            } else {
                runStart = -1;
                runLength = 0;
            }
        }
        return bestLength < 2 ? new ZeroRun(-1, 0) : new ZeroRun(bestStart, bestLength);
    }

    /** True when {@code candidate} falls inside {@code network}. */
    public static boolean contains(Object network, Object candidate) {
        Address left = toAddress(network);
        Address right = toAddress(candidate);
        if (left == null || right == null || right.prefix() < left.prefix()) {
            return false;
        }
        return mask(right.value(), left.prefix()).equals(mask(left.value(), left.prefix()));
    }

    public static boolean containedBy(Object left, Object right) {
        return contains(right, left);
    }

    public static boolean overlaps(Object left, Object right) {
        Address first = toAddress(left);
        Address second = toAddress(right);
        if (first == null || second == null) {
            return false;
        }
        int prefix = Math.min(first.prefix(), second.prefix());
        return mask(first.value(), prefix).equals(mask(second.value(), prefix));
    }

    private static Address toAddress(Object value) {
        if (value instanceof Address address) {
            return address;
        }
        if (value == null) {
            return null;
        }
        try {
            return parse(String.valueOf(value));
        } catch (IllegalArgumentException e) {
            return null;
        }
    }
}
