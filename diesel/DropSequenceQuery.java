package diesel;

public final class DropSequenceQuery implements Query<Void> {
    private final String name;
    private final boolean ifExists;
    private final boolean cascade;

    public DropSequenceQuery(String name) {
        this(name, false, false);
    }

    public DropSequenceQuery(String name, boolean cascade) {
        this(name, false, cascade);
    }

    public DropSequenceQuery(String name, boolean ifExists, boolean cascade) {
        if (name == null || name.isBlank()) {
            throw new IllegalArgumentException("DROP SEQUENCE requires a sequence name");
        }
        this.name = name;
        this.ifExists = ifExists;
        this.cascade = cascade;
    }

    public String getName() {
        return name;
    }

    public boolean isIfExists() {
        return ifExists;
    }

    public boolean isCascade() {
        return cascade;
    }

    @Override
    public Void execute(Table table) {
        throw new UnsupportedOperationException("DROP SEQUENCE requires a Database context");
    }

    @Override
    public Void execute(Database database, long txid) {
        database.dropSequence(this, null);
        return null;
    }
}
