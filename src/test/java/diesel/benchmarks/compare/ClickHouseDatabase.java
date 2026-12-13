package diesel.benchmarks.compare;

import java.sql.SQLException;

final class ClickHouseDatabase extends JdbcDatabase {

    private static final String DEFAULT_URL = "jdbc:clickhouse://localhost:8123/tpch";

    ClickHouseDatabase() throws SQLException {
        this(System.getenv().getOrDefault("DIESEL_CLICKHOUSE_URL", DEFAULT_URL),
                System.getenv().getOrDefault("DIESEL_CLICKHOUSE_USER", "default"),
                System.getenv().getOrDefault("DIESEL_CLICKHOUSE_PASSWORD", ""));
    }

    private ClickHouseDatabase(String url, String user, String password) throws SQLException {
        super(url, user, password);
    }

    @Override
    public String engine() {
        return "clickhouse";
    }

    @Override
    protected String createTable(String name, String columns) {
        String clickHouseColumns = columns.replaceAll("BIGINT", "Int64")
                .replaceAll("VARCHAR\\([0-9]+\\)", "String")
                .replaceAll("DECIMAL\\(12,2\\)", "Decimal(12,2)")
                .replaceAll("DATE", "Date");
        return "CREATE TABLE " + name + " " + clickHouseColumns + " ENGINE = MergeTree ORDER BY tuple()";
    }
}
