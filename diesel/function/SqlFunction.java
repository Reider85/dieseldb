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

    public SqlFunction(String name, List<String> parameterNames, List<Class<?>> parameterTypes,
                       Class<?> returnType, String returnTypeName, String language, String bodySql) {
        this(name, parameterNames, parameterTypes, returnType, returnTypeName, language,
                FunctionVolatility.VOLATILE, bodySql);
    }

    public SqlFunction(String name, List<String> parameterNames, List<Class<?>> parameterTypes,
                       Class<?> returnType, String returnTypeName, String language,
                       FunctionVolatility volatility, String bodySql) {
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
            rendered.add(names.get(i) + ":" + FunctionTypes.canonicalTypeName(parameterTypes.get(i)));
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
        if (params != null && !params.isBlank()) {
            for (String part : params.split(",")) {
                String[] pair = part.split(":", 2);
                if (pair.length != 2) {
                    throw new IllegalArgumentException("Invalid stored function parameter: " + part);
                }
                names.add(pair[0]);
                types.add(FunctionTypes.javaType(pair[1]));
            }
        }
        return new SqlFunction(name, names, types, FunctionTypes.javaType(returnTypeName),
                returnTypeName, language, volatility, bodySql);
    }

    public static String key(String name, List<Class<?>> types) {
        List<String> rendered = types.stream().map(FunctionTypes::canonicalTypeName).toList();
        return name.toUpperCase(Locale.ROOT) + "(" + String.join(",", rendered) + ")";
    }

    public static String nameKey(String name) {
        return name.toUpperCase(Locale.ROOT);
    }
}
