package diesel.benchmarks.compare;

import java.sql.SQLException;

final class MysqlDatabase extends JdbcDatabase {

    private static final String DEFAULT_URL = "jdbc:mysql://localhost:3306/tpch"
            + "?useSSL=false&allowPublicKeyRetrieval=true&serverTimezone=UTC&rewriteBatchedStatements=true";

    MysqlDatabase() throws SQLException {
        this(System.getenv().getOrDefault("DIESEL_MYSQL_URL", DEFAULT_URL),
                System.getenv().getOrDefault("DIESEL_MYSQL_USER", "tpch"),
                System.getenv().getOrDefault("DIESEL_MYSQL_PASSWORD", "tpch"));
    }

    private MysqlDatabase(String url, String user, String password) throws SQLException {
        super(url, user, password);
    }

    @Override
    public String engine() {
        return "mysql8";
    }

    @Override
    protected String createTable(String name, String columns) {
        return "CREATE TABLE " + name + " " + columns;
    }
}
