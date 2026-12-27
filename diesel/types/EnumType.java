package diesel.types;

import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Set;

/** SQL ENUM support: named, ordered label sets stored as canonical strings. */
public final class EnumType {
    public static final String TYPE_NAME = "ENUM";
    public static final String TYPES_TABLE = "DIESEL_TYPES";
    public static final String NAME_COLUMN = "TYPE_NAME";
    public static final String VALUES_COLUMN = "TYPE_VALUES";

    private EnumType() {
        throw new AssertionError("No instances");
    }

    /** Parses the label list of {@code CREATE TYPE name AS ENUM ('a', 'b')}. */
    public static List<String> parseLabels(String definitions) {
        String body = extractBody(definitions);
        List<String> labels = new ArrayList<>();
        Set<String> seen = new LinkedHashSet<>();
        if (!body.isEmpty()) {
            for (String raw : splitLabels(body)) {
                String label = unquoteLabel(raw);
                if (!seen.add(label)) {
                    throw new IllegalArgumentException("Duplicate ENUM label: " + label);
                }
                labels.add(label);
            }
        }
        if (labels.isEmpty()) {
            throw new IllegalArgumentException("ENUM must declare at least one label");
        }
        return List.copyOf(labels);
    }

    private static String extractBody(String definitions) {
        String text = definitions == null ? "" : definitions.trim();
        if (text.regionMatches(true, 0, TYPE_NAME + " ", 0, TYPE_NAME.length() + 1)) {
            text = text.substring(TYPE_NAME.length()).trim();
        }
        if (!text.startsWith("(") || !text.endsWith(")")) {
            throw new IllegalArgumentException("ENUM definitions must be enclosed in parentheses: " + definitions);
        }
        return text.substring(1, text.length() - 1).trim();
    }

    private static String unquoteLabel(String raw) {
        String label = raw.trim();
        if (label.length() >= 2 && label.charAt(0) == '\'' && label.charAt(label.length() - 1) == '\'') {
            label = label.substring(1, label.length() - 1).replace("''", "'");
        }
        if (label.isEmpty()) {
            throw new IllegalArgumentException("ENUM labels must not be empty");
        }
        return label;
    }

    private static List<String> splitLabels(String body) {
        List<String> parts = new ArrayList<>();
        SplitState state = new SplitState();
        int i = 0;
        while (i < body.length()) {
            char c = body.charAt(i);
            if (c == '\'') {
                i += state.consumeQuote(body, i);
            } else if (!state.quoted) {
                state.consume(body, i, c, parts);
            }
            i++;
        }
        if (state.quoted || state.depth != 0) {
            throw new IllegalArgumentException("Unbalanced ENUM definition: " + body);
        }
        parts.add(body.substring(state.start));
        return parts;
    }

    private static final class SplitState {
        int depth;
        boolean quoted;
        int start;

        /** Returns the number of extra characters consumed by an escaped quote pair. */
        int consumeQuote(String body, int index) {
            if (quoted && index + 1 < body.length() && body.charAt(index + 1) == '\'') {
                return 1;
            }
            quoted = !quoted;
            return 0;
        }

        void consume(String body, int index, char c, List<String> parts) {
            if (c == '(') {
                depth++;
            } else if (c == ')') {
                depth--;
            } else if (depth == 0 && c == ',') {
                parts.add(body.substring(start, index));
                start = index + 1;
            }
        }
    }

    public static boolean isMember(List<String> labels, Object value) {
        if (value == null || labels == null) {
            return false;
        }
        String text = value.toString();
        for (String label : labels) {
            if (label.equals(text)) {
                return true;
            }
        }
        return false;
    }

    /** Returns the canonical label or throws when the value is not a member. */
    public static String validate(String enumName, List<String> labels, Object value, String column) {
        String text = value == null ? null : value.toString();
        if (isMember(labels, text)) {
            return text;
        }
        throw new IllegalArgumentException("Value '" + text + "' is not a member of ENUM " + enumName
                + (column == null ? "" : " for column " + column));
    }

    /** Renders a type definition for SHOW CREATE TABLE / catalog round-trips. */
    public static String render(List<String> labels) {
        List<String> quoted = new ArrayList<>();
        for (String label : labels) {
            quoted.add("'" + label.replace("'", "''") + "'");
        }
        return TYPE_NAME + " (" + String.join(", ", quoted) + ")";
    }

    public static String key(String name) {
        return name == null ? "" : name.toUpperCase(Locale.ROOT);
    }
}
