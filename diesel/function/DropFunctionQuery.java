package diesel.function;

import diesel.Database;
import diesel.Query;
import diesel.Table;
import java.util.List;

public record DropFunctionQuery(String name, List<Class<?>> parameterTypes) implements Query<Void> {
    public DropFunctionQuery {
        parameterTypes = List.copyOf(parameterTypes);
    }

    public String getName() {
        return name;
    }

    public List<Class<?>> getParameterTypes() {
        return parameterTypes;
    }

    @Override
    public Void execute(Table table) {
        throw new UnsupportedOperationException("DROP FUNCTION requires database context");
    }

    @Override
    public Void execute(Database database, long txid) {
        database.dropFunction(this);
        return null;
    }

    @Override
    public Table extractTableForQuery(Database database, long txid) {
        return null;
    }
}
