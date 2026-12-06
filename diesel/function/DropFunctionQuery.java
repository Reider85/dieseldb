package diesel.function;

import diesel.Database;
import diesel.Query;
import diesel.Table;
import java.util.List;

public final class DropFunctionQuery implements Query<Void> {
    private final String name;
    private final List<Class<?>> parameterTypes;

    public DropFunctionQuery(String name, List<Class<?>> parameterTypes) {
        this.name = name;
        this.parameterTypes = List.copyOf(parameterTypes);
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
