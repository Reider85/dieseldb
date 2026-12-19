package diesel.benchmarks.compare;

import java.sql.SQLException;

final class ClickHouseDatabase extends JdbcDatabase {

    private static final String DEFAULT_URL = "jdbc:clickhouse://localhost:8123/tpch?compress=false";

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
        String clickHouseColumns = columns.replaceAll("(?i)\\bBIGINT\\b", "Int64")
                .replaceAll("(?i)\\bVARCHAR\\([0-9]+\\)", "String")
                .replaceAll("(?i)\\bDECIMAL\\(12,2\\)", "Decimal(12,2)")
                .replaceAll("(?i)\\bDATE\\b", "Date");
        return "CREATE TABLE " + name + " " + clickHouseColumns + " ENGINE = MergeTree ORDER BY tuple()";
    }
}
