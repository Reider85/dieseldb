package diesel.security.column;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Applies masking policies to SELECT result rows before they are returned to
 * the client (prompt4 #122). Row filtering by RLS has already happened at
 * this point; masking only changes the exposed value.
 */
public final class MaskingApplier {

    private static final Pattern SELECT_STATEMENT = Pattern.compile(
            "(?is)^\\s*(?:EXPLAIN\\s+(?:(?:ANALYZE|VERBOSE)\\s+){0,2})?SELECT\\b");
    private static final Pattern TABLE_NAME = Pattern.compile(
            "(?is)\\bFROM\\s+(\"[^\"]*\"|[A-Za-z_]\\w*)");

    private MaskingApplier() {
    }

    private record MaskedRow(Object row, boolean changed) {
    }

    public static Object apply(String sql, Object result, MaskingPolicyRegistry registry, String user) {
        if (registry.isEmpty() || !(result instanceof List<?> rows)) {
            return result;
        }
        if (!SELECT_STATEMENT.matcher(sql == null ? "" : sql).find()) {
            return result;
        }
        Matcher from = TABLE_NAME.matcher(sql);
        if (!from.find()) {
            return result;
        }
        return maskRows(result, rows, registry, user, unquote(from.group(1)));
    }

    private static Object maskRows(Object result, List<?> rows, MaskingPolicyRegistry registry,
                                   String user, String table) {
        List<Object> masked = new ArrayList<>(rows.size());
        boolean changed = false;
        for (Object item : rows) {
            MaskedRow maskedRow = maskRow(item, registry, user, table);
            masked.add(maskedRow.row());
            changed |= maskedRow.changed();
        }
        return changed ? masked : result;
    }

    private static MaskedRow maskRow(Object item, MaskingPolicyRegistry registry,
                                     String user, String table) {
        if (!(item instanceof Map<?, ?> source)) {
            return new MaskedRow(item, false);
        }
        Map<String, Object> copy = new LinkedHashMap<>();
        for (Map.Entry<?, ?> entry : source.entrySet()) {
            copy.put(String.valueOf(entry.getKey()), entry.getValue());
        }
        return new MaskedRow(copy, applyPolicies(copy, registry, user, table));
    }

    private static boolean applyPolicies(Map<String, Object> copy, MaskingPolicyRegistry registry,
                                         String user, String table) {
        boolean changed = false;
        for (String key : new ArrayList<>(copy.keySet())) {
            List<MaskingPolicy> policies = registry.policiesFor(table, unqualify(key));
            for (MaskingPolicy policy : policies) {
                copy.put(key, policy.apply(copy, user));
                changed = true;
            }
        }
        return changed;
    }

    private static String unquote(String identifier) {
        String value = identifier.trim();
        if (value.length() >= 2 && value.charAt(0) == '"' && value.charAt(value.length() - 1) == '"') {
            return value.substring(1, value.length() - 1);
        }
        return value;
    }

    private static String unqualify(String key) {
        int dot = key.lastIndexOf('.');
        return dot < 0 ? key : key.substring(dot + 1);
    }
}
