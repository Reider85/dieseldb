package diesel.fts;

import java.util.Collection;

public final class Highlighter {

    public static final int DEFAULT_MAX_LENGTH = 200;

    public Highlighter() {
        // intentionally empty: stateless utility whose highlighting methods use no instance state.
    }

    public String highlight(String text, Collection<String> terms, Language language) {
        return highlight(text, terms, language, DEFAULT_MAX_LENGTH);
    }

    public String highlight(String text, Collection<String> terms, Language language, int maxLength) {
        if (text == null || text.isEmpty()) {
            return "";
        }
        Tokenizer tokenizer = language == null ? new Tokenizer(Language.EN) : new Tokenizer(language);
        java.util.List<int[]> ranges = tokenizer.matchRanges(text, terms);
        if (maxLength <= 0 || text.length() <= maxLength) {
            return appendRanges(new StringBuilder(), text, ranges, 0, text.length()).toString();
        }

        int firstStart = ranges.isEmpty() ? 0 : ranges.get(0)[0];
        int matchLength = ranges.isEmpty() ? 0 : ranges.get(0)[1] - ranges.get(0)[0];
        int start = Math.max(0, firstStart - Math.max(0, (maxLength - matchLength) / 2));
        start = moveForwardToBoundary(text, start, firstStart);
        int end = Math.min(text.length(), start + maxLength);
        end = moveBackToBoundary(text, end, start);
        if (end <= start) {
            end = Math.min(text.length(), start + maxLength);
        }

        StringBuilder out = new StringBuilder();
        if (start > 0) {
            out.append("...");
        }
        appendRanges(out, text, ranges, start, end);
        if (end < text.length()) {
            out.append("...");
        }
        return out.toString();
    }

    private static StringBuilder appendRanges(StringBuilder out, String text, java.util.List<int[]> ranges,
                                              int start, int end) {
        int cursor = start;
        for (int[] range : ranges) {
            int from = Math.max(range[0], start);
            int to = Math.min(range[1], end);
            if (from >= to || to <= start || from >= end) {
                continue;
            }
            out.append(text, cursor, from);
            out.append("<b>").append(text, from, to).append("</b>");
            cursor = to;
        }
        out.append(text, cursor, end);
        return out;
    }

    private static int moveForwardToBoundary(String text, int start, int limit) {
        if (start <= 0 || start >= text.length() || start >= limit) {
            return start;
        }
        for (int i = start; i < limit; i++) {
            if (Character.isWhitespace(text.charAt(i))) {
                return i + 1;
            }
        }
        return start;
    }

    private static int moveBackToBoundary(String text, int end, int start) {
        if (end <= start || end >= text.length()) {
            return end;
        }
        for (int i = end; i > start; i--) {
            if (Character.isWhitespace(text.charAt(i - 1))) {
                return i;
            }
        }
        return end;
    }
}
