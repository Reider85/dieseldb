package diesel.function;

import java.io.Serializable;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;

public final class SqlFunction implements Serializable {
    private static final long serialVersionUID = 1L;

    public record ReturnColumn(String name, Class<?> type) implements Serializable {
        private static final long serialVersionUID = 1L;
    }

    public static final String FUNCTIONS_TABLE = "DIESEL_FUNCTIONS";
    public static final String KEY_COLUMN = "FUNCTION_KEY";
    public static final String PARAMS_COLUMN = "PARAMS";
    public static final String RETURNS_COLUMN = "RETURNS_TYPE";
    public static final String LANGUAGE_COLUMN = "LANGUAGE";
    public static final String VOLATILITY_COLUMN = "VOLATILITY";
    public static final String BODY_COLUMN = "BODY";
    public static final String DROPPED_PREFIX = "DROPPED:";

    private final String name;
    private final Map<String, Class<?>> parameters;
    private final List<Class<?>> parameterTypes;
    private final Class<?> returnType;
    private final String returnTypeName;
    private final String language;
    private final FunctionVolatility volatility;
    private final String bodySql;
    private final String key;
    private final List<ReturnColumn> returnColumns;
    private final Map<String, DefaultArgument> defaults;

    public SqlFunction(String name, List<String> parameterNames, List<Class<?>> parameterTypes,
                       Class<?> returnType, String returnTypeName, String language, String bodySql) {
        this(name, parameterNames, parameterTypes, returnType, returnTypeName, language,
                FunctionVolatility.VOLATILE, bodySql);
    }

    public SqlFunction(String name, List<String> parameterNames, List<Class<?>> parameterTypes,
                       Class<?> returnType, String returnTypeName, String language,
                       FunctionVolatility volatility, String bodySql) {
        this(name, parameterNames, parameterTypes, returnType, returnTypeName, language, volatility,
                bodySql, List.of(), Map.of());
    }

    public SqlFunction(String name, List<String> parameterNames, List<Class<?>> parameterTypes,
                       Class<?> returnType, String returnTypeName, String language,
                       FunctionVolatility volatility, String bodySql,
                       List<ReturnColumn> returnColumns, Map<String, DefaultArgument> defaults) {
        if (parameterNames.size() != parameterTypes.size()) {
            throw new IllegalArgumentException("Function parameter names and types do not match");
        }
        this.name = name;
        this.parameterTypes = List.copyOf(parameterTypes);
        Map<String, Class<?>> ordered = new LinkedHashMap<>();
        for (int i = 0; i < parameterNames.size(); i++) {
            ordered.put(parameterNames.get(i).toUpperCase(Locale.ROOT), parameterTypes.get(i));
        }
        this.parameters = Collections.unmodifiableMap(ordered);
        this.returnType = returnType;
        this.returnTypeName = returnTypeName.toUpperCase(Locale.ROOT);
        this.language = language;
        this.volatility = volatility == null ? FunctionVolatility.VOLATILE : volatility;
        this.bodySql = bodySql;
        this.key = key(name, parameterTypes);
        this.returnColumns = returnColumns == null ? List.of() : List.copyOf(returnColumns);
        Map<String, DefaultArgument> orderedDefaults = new LinkedHashMap<>();
        if (defaults != null) {
            defaults.forEach((parameter, argument) ->
                    orderedDefaults.put(parameter.toUpperCase(Locale.ROOT), argument));
        }
        this.defaults = Collections.unmodifiableMap(orderedDefaults);
    }

    public String getName() {
        return name;
    }

    public Map<String, Class<?>> getParameters() {
        return parameters;
    }

    public List<Class<?>> getParameterTypes() {
        return parameterTypes;
    }

    public Class<?> getReturnType() {
        return returnType;
    }

    public String getReturnTypeName() {
        return returnTypeName;
    }

    public String getLanguage() {
        return language;
    }

    public FunctionVolatility getVolatility() {
        return volatility;
    }

    public String getBodySql() {
        return bodySql;
    }

    public List<ReturnColumn> getReturnColumns() {
        return returnColumns;
    }

    public boolean isTableReturning() {
        return !returnColumns.isEmpty();
    }

    public DefaultArgument getDefault(String parameterName) {
        return parameterName == null ? null : defaults.get(parameterName.toUpperCase(Locale.ROOT));
    }

    public String getBodyExpression() {
        String body = bodySql.trim();
        if (body.endsWith(";")) {
            body = body.substring(0, body.length() - 1).trim();
        }
        if (body.regionMatches(true, 0, "SELECT", 0, 6)) {
            body = body.substring(6).trim();
        }
        return body;
    }

    public String key() {
        return key;
    }

    public String renderParameters() {
        List<String> names = new ArrayList<>(parameters.keySet());
        List<String> rendered = new ArrayList<>();
        for (int i = 0; i < names.size(); i++) {
            String parameter = names.get(i) + ":" + FunctionTypes.canonicalTypeName(parameterTypes.get(i));
            DefaultArgument argument = defaults.get(names.get(i));
            if (argument != null) {
                parameter += "=" + argument.expression();
            }
            rendered.add(parameter);
        }
        return String.join(",", rendered);
    }

    public static SqlFunction fromPersisted(String name, String params, String returnTypeName,
                                            String language, String bodySql) {
        return fromPersisted(name, params, returnTypeName, language, FunctionVolatility.VOLATILE, bodySql);
    }

    public static SqlFunction fromPersisted(String name, String params, String returnTypeName,
                                            String language, FunctionVolatility volatility, String bodySql) {
        List<String> names = new ArrayList<>();
        List<Class<?>> types = new ArrayList<>();
        Map<String, DefaultArgument> defaults = new LinkedHashMap<>();
        parseParameters(params, names, types, defaults);
        java.util.regex.Matcher table = java.util.regex.Pattern.compile("(?is)^TABLE\\s*\\((.*)\\)\\s*$")
                .matcher(returnTypeName == null ? "" : returnTypeName.trim());
        if (table.matches()) {
            return new SqlFunction(name, names, types, Object.class, returnTypeName, language,
                    volatility, bodySql, parseTableColumns(table.group(1)), defaults);
        }
        return new SqlFunction(name, names, types, FunctionTypes.javaType(returnTypeName),
                returnTypeName, language, volatility, bodySql, List.of(), defaults);
    }

    private static void parseParameters(String params, List<String> names, List<Class<?>> types,
                                        Map<String, DefaultArgument> defaults) {
        if (params == null || params.isBlank()) {
            return;
        }
        for (String part : splitTopLevel(params, ',')) {
            parseParameter(part, names, types, defaults);
        }
    }

    private static void parseParameter(String part, List<String> names, List<Class<?>> types,
                                       Map<String, DefaultArgument> defaults) {
        List<String> pairAndDefault = splitTopLevel(part, '=');
        String[] pair = pairAndDefault.get(0).split(":", 2);
        if (pair.length != 2) {
            throw new IllegalArgumentException("Invalid stored function parameter: " + part);
        }
        names.add(pair[0]);
        types.add(FunctionTypes.javaType(pair[1]));
        if (pairAndDefault.size() > 1) {
            defaults.put(pair[0], DefaultArgument.parse(pairAndDefault.get(1)));
        }
    }

    private static List<ReturnColumn> parseTableColumns(String definition) {
        List<ReturnColumn> columns = new ArrayList<>();
        for (String part : splitTopLevel(definition, ',')) {
            columns.add(parseTableColumn(part, columns.size()));
        }
        return columns;
    }

    private static ReturnColumn parseTableColumn(String part, int columnCount) {
        java.util.regex.Matcher column = java.util.regex.Pattern.compile(
                "(?i)^\\s*(?:(\"[^\"]*\"|[A-Za-z_]\\w*)\\s+)?([\\w\\[\\]]+)\\s*$")
                .matcher(part.trim());
        if (!column.matches()) {
            throw new IllegalArgumentException("Invalid table function column: " + part);
        }
        String columnName = column.group(1) == null ? "COLUMN" + (columnCount + 1) : column.group(1);
        if (columnName.startsWith("\"") && columnName.endsWith("\"")) {
            columnName = columnName.substring(1, columnName.length() - 1);
        }
        return new ReturnColumn(columnName, FunctionTypes.javaType(column.group(2)));
    }

    private static List<String> splitTopLevel(String text, char delimiter) {
        List<String> parts = new ArrayList<>();
        int depth = 0;
        boolean quoted = false;
        int start = 0;
        for (int i = 0; i < text.length(); i++) {
            char c = text.charAt(i);
            if (c == '\'') {
                quoted = !quoted;
            } else if (!quoted && c == '(') {
                depth++;
            } else if (!quoted && c == ')') {
                depth--;
            } else if (!quoted && depth == 0 && c == delimiter) {
                parts.add(text.substring(start, i));
                start = i + 1;
            }
        }
        parts.add(text.substring(start));
        return parts;
    }

    public static String key(String name, List<Class<?>> types) {
        List<String> rendered = types.stream().map(FunctionTypes::canonicalTypeName).toList();
        return name.toUpperCase(Locale.ROOT) + "(" + String.join(",", rendered) + ")";
    }

    public static String nameKey(String name) {
        return name.toUpperCase(Locale.ROOT);
    }
}
