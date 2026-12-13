package diesel.benchmarks.compare;

import java.sql.SQLException;

final class PostgresDatabase extends JdbcDatabase {

    private static final String DEFAULT_URL = "jdbc:postgresql://localhost:5432/tpch";

    PostgresDatabase() throws SQLException {
        this(System.getenv().getOrDefault("DIESEL_PG_URL", DEFAULT_URL),
                System.getenv().getOrDefault("DIESEL_PG_USER", "tpch"),
                System.getenv().getOrDefault("DIESEL_PG_PASSWORD", "tpch"));
    }

    private PostgresDatabase(String url, String user, String password) throws SQLException {
        super(url, user, password);
    }

    @Override
    public String engine() {
        return "postgresql16";
    }

    @Override
    protected String createTable(String name, String columns) {
        return "CREATE TABLE " + name + " " + columns;
    }
}
