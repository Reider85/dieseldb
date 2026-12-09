package diesel;

import diesel.security.tde.EncryptionPolicy;

/** Parsed CREATE TABLESPACE ... ENCRYPTION = 'AES-256-GCM' (prompt4 #125). */
public final class CreateTablespaceQuery implements Query<Void> {
    private final String name;
    private final String location;
    private final String algorithm;
    private final boolean explicitEncryption;

    public CreateTablespaceQuery(String name, String location, String algorithm, boolean explicitEncryption) {
        this.name = name;
        this.location = location;
        this.algorithm = algorithm == null ? EncryptionPolicy.ALGORITHM_NONE : algorithm;
        this.explicitEncryption = explicitEncryption;
    }

    public String getName() {
        return name;
    }

    public String getLocation() {
        return location;
    }

    public String getAlgorithm() {
        return algorithm;
    }

    public boolean isExplicitEncryption() {
        return explicitEncryption;
    }

    @Override
    public Void execute(Table table) {
        throw new UnsupportedOperationException("CREATE TABLESPACE requires database context");
    }

    @Override
    public Void execute(Database database, long txid) {
        database.createTablespace(this);
        return null;
    }

    @Override
    public Table extractTableForQuery(Database database, long txid) {
        return null;
    }
}
