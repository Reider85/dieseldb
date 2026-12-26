package diesel;

import diesel.types.EnumType;
import java.util.List;

/** Parsed {@code CREATE TYPE name AS ENUM ('a', 'b')} (prompt4 #108). */
public record CreateTypeQuery(String name, List<String> labels) implements Query<Void> {
    public CreateTypeQuery {
        labels = List.copyOf(labels);
    }

    public String getName() {
        return name;
    }

    public List<String> getLabels() {
        return labels;
    }

    public String key() {
        return EnumType.key(name);
    }

    @Override
    public Void execute(Table table) {
        throw new UnsupportedOperationException("CREATE TYPE requires database context");
    }

    @Override
    public Void execute(Database database, long txid) {
        database.createType(this);
        return null;
    }

    @Override
    public Table extractTableForQuery(Database database, long txid) {
        return null;
    }
}
