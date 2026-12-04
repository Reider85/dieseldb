package diesel.view;

import java.util.LinkedHashSet;
import java.util.Locale;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

public final class ViewDefinition {

    private static final Pattern SOURCE_TABLE = Pattern.compile(
            "\\b(?:FROM|JOIN)\\s+([A-Za-z_][A-Za-z0-9_$]*)", Pattern.CASE_INSENSITIVE);

    private final String viewName;
    private final String selectSql;
    private final Set<String> sourceTables;
    private final boolean checkOption;

    public ViewDefinition(String viewName, String selectSql) {
        if (viewName == null || viewName.isBlank() || selectSql == null || selectSql.isBlank()) {
            throw new IllegalArgumentException("VIEW requires a name and a SELECT statement");
        }
        ViewSql.CheckOption parsed = ViewSql.stripCheckOption(selectSql);
        this.viewName = viewName;
        this.selectSql = parsed.sql();
        this.checkOption = parsed.enabled();
        this.sourceTables = extractSourceTables(this.selectSql);
    }

    public String getViewName() {
        return viewName;
    }

    public String getSelectSql() {
        return selectSql;
    }

    public Set<String> getSourceTables() {
        return sourceTables;
    }

    public boolean hasCheckOption() {
        return checkOption;
    }

    public String persistedSelectSql() {
        return checkOption ? selectSql + " WITH CHECK OPTION" : selectSql;
    }

    public String key() {
        return key(viewName);
    }

    public static String key(String viewName) {
        return viewName == null ? "" : viewName.trim().toUpperCase(Locale.ROOT);
    }

    private static Set<String> extractSourceTables(String selectSql) {
        Set<String> tables = new LinkedHashSet<>();
        Matcher matcher = SOURCE_TABLE.matcher(selectSql);
        while (matcher.find()) {
            tables.add(matcher.group(1).toUpperCase(Locale.ROOT));
        }
        return Set.copyOf(tables);
    }
}
