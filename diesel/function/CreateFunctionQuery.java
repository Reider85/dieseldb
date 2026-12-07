package diesel.function;

import diesel.Database;
import diesel.Query;
import diesel.Table;
import java.util.List;
import java.util.Map;

public final class CreateFunctionQuery implements Query<Void> {
    private final String name;
    private final List<String> parameterNames;
    private final List<Class<?>> parameterTypes;
    private final Class<?> returnType;
    private final String returnTypeName;
    private final String language;
    private final FunctionVolatility volatility;
    private final String bodySql;
    private final List<SqlFunction.ReturnColumn> returnColumns;
    private final Map<String, DefaultArgument> defaults;

    public CreateFunctionQuery(String name, List<String> parameterNames, List<Class<?>> parameterTypes,
                               Class<?> returnType, String returnTypeName, String language, String bodySql) {
        this(name, parameterNames, parameterTypes, returnType, returnTypeName, language,
                FunctionVolatility.VOLATILE, bodySql);
    }

    public CreateFunctionQuery(String name, List<String> parameterNames, List<Class<?>> parameterTypes,
                               Class<?> returnType, String returnTypeName, String language,
                               FunctionVolatility volatility, String bodySql) {
        this(name, parameterNames, parameterTypes, returnType, returnTypeName, language, volatility,
                bodySql, List.of(), Map.of());
    }

    public CreateFunctionQuery(String name, List<String> parameterNames, List<Class<?>> parameterTypes,
                               Class<?> returnType, String returnTypeName, String language,
                               FunctionVolatility volatility, String bodySql,
                               List<SqlFunction.ReturnColumn> returnColumns,
                               Map<String, DefaultArgument> defaults) {
        this.name = name;
        this.parameterNames = List.copyOf(parameterNames);
        this.parameterTypes = List.copyOf(parameterTypes);
        this.returnType = returnType;
        this.returnTypeName = returnTypeName;
        this.language = language;
        this.volatility = volatility == null ? FunctionVolatility.VOLATILE : volatility;
        this.bodySql = bodySql;
        this.returnColumns = List.copyOf(returnColumns);
        this.defaults = Map.copyOf(defaults);
    }

    public SqlFunction toFunction() {
        return new SqlFunction(name, parameterNames, parameterTypes, returnType, returnTypeName,
                language, volatility, bodySql, returnColumns, defaults);
    }

    public FunctionVolatility getVolatility() {
        return volatility;
    }

    public String getName() {
        return name;
    }

    @Override
    public Void execute(Table table) {
        throw new UnsupportedOperationException("CREATE FUNCTION requires database context");
    }

    @Override
    public Void execute(Database database, long txid) {
        database.createFunction(this);
        return null;
    }

    @Override
    public Table extractTableForQuery(Database database, long txid) {
        return null;
    }
}
