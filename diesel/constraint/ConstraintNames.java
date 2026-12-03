package diesel.constraint;

import java.util.Locale;

/** Shared normalization and implicit naming for named constraints (prompt4 #93). */
public final class ConstraintNames {
    private ConstraintNames() {
    }

    public static String normalize(String name) {
        if (name == null) {
            return null;
        }
        String trimmed = name.trim();
        if (trimmed.length() >= 2 && trimmed.charAt(0) == '"'
                && trimmed.charAt(trimmed.length() - 1) == '"') {
            trimmed = trimmed.substring(1, trimmed.length() - 1);
        }
        return trimmed.toUpperCase(Locale.ROOT);
    }

    public static String implicitNotNull(String table, String column) {
        return normalize("NN_" + table + "_" + column);
    }

    public static String implicitDefault(String table, String column) {
        return normalize("DF_" + table + "_" + column);
    }
}
