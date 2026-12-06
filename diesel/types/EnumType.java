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
        String text = definitions == null ? "" : definitions.trim();
        if (text.regionMatches(true, 0, TYPE_NAME + " ", 0, TYPE_NAME.length() + 1)) {
            text = text.substring(TYPE_NAME.length()).trim();
        }
        if (!text.startsWith("(") || !text.endsWith(")")) {
            throw new IllegalArgumentException("ENUM definitions must be enclosed in parentheses: " + definitions);
        }
        String body = text.substring(1, text.length() - 1).trim();
        List<String> labels = new ArrayList<>();
        Set<String> seen = new LinkedHashSet<>();
        if (!body.isEmpty()) {
            for (String raw : splitLabels(body)) {
                String label = raw.trim();
                if (label.length() >= 2 && label.charAt(0) == '\'' && label.charAt(label.length() - 1) == '\'') {
                    label = label.substring(1, label.length() - 1).replace("''", "'");
                }
                if (label.isEmpty()) {
                    throw new IllegalArgumentException("ENUM labels must not be empty");
                }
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

    private static List<String> splitLabels(String body) {
        List<String> parts = new ArrayList<>();
        int depth = 0;
        boolean quoted = false;
        int start = 0;
        for (int i = 0; i < body.length(); i++) {
            char c = body.charAt(i);
            if (c == '\'') {
                if (quoted && i + 1 < body.length() && body.charAt(i + 1) == '\'') {
                    i++;
                } else {
                    quoted = !quoted;
                }
            } else if (!quoted && c == '(') {
                depth++;
            } else if (!quoted && c == ')') {
                depth--;
            } else if (!quoted && depth == 0 && c == ',') {
                parts.add(body.substring(start, i));
                start = i + 1;
            }
        }
        if (quoted || depth != 0) {
            throw new IllegalArgumentException("Unbalanced ENUM definition: " + body);
        }
        parts.add(body.substring(start));
        return parts;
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
