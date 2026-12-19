package diesel.benchmarks.compare;

import diesel.benchmarks.tpch.TpcHDataset;

import java.math.BigDecimal;
import java.sql.Connection;
import java.sql.Date;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;

/** Shared JDBC implementation: schema creation, batch insert and canonical result mapping. */
abstract class JdbcDatabase implements ExternalDatabase {

    private static final List<String> DDL = List.of(
            "REGION (R_REGIONKEY BIGINT, R_NAME VARCHAR(64), R_COMMENT VARCHAR(128))",
            "NATION (N_NATIONKEY BIGINT, N_NAME VARCHAR(64), N_REGIONKEY BIGINT, N_COMMENT VARCHAR(128))",
            "PART (P_PARTKEY BIGINT, P_NAME VARCHAR(128), P_MFGR VARCHAR(64), P_BRAND VARCHAR(64), "
                    + "P_TYPE VARCHAR(64), P_SIZE BIGINT, P_CONTAINER VARCHAR(32), "
                    + "P_RETAILPRICE DECIMAL(12,2), P_COMMENT VARCHAR(128))",
            "SUPPLIER (S_SUPPKEY BIGINT, S_NAME VARCHAR(64), S_ADDRESS VARCHAR(128), "
                    + "S_NATIONKEY BIGINT, S_PHONE VARCHAR(32), S_ACCTBAL DECIMAL(12,2), S_COMMENT VARCHAR(128))",
            "PARTSUPP (PS_ID BIGINT, PS_PARTKEY BIGINT, PS_SUPPKEY BIGINT, PS_AVAILQTY BIGINT, "
                    + "PS_SUPPLYCOST DECIMAL(12,2), PS_COMMENT VARCHAR(128))",
            "CUSTOMER (C_CUSTKEY BIGINT, C_NAME VARCHAR(64), C_ADDRESS VARCHAR(128), "
                    + "C_NATIONKEY BIGINT, C_PHONE VARCHAR(32), C_ACCTBAL DECIMAL(12,2), "
                    + "C_MKTSEGMENT VARCHAR(32), C_COMMENT VARCHAR(128))",
            "ORDERS (O_ORDERKEY BIGINT, O_CUSTKEY BIGINT, O_ORDERSTATUS VARCHAR(8), "
                    + "O_TOTALPRICE DECIMAL(12,2), O_ORDERDATE DATE, O_ORDERPRIORITY VARCHAR(32), "
                    + "O_CLERK VARCHAR(32), O_SHIPPRIORITY BIGINT, O_COMMENT VARCHAR(128))",
            "LINEITEM (L_ID BIGINT, L_ORDERKEY BIGINT, L_PARTKEY BIGINT, L_SUPPKEY BIGINT, "
                    + "L_LINENUMBER BIGINT, L_QUANTITY BIGINT, L_EXTENDEDPRICE DECIMAL(12,2), "
                    + "L_DISCOUNT DECIMAL(12,2), L_TAX DECIMAL(12,2), L_RETURNFLAG VARCHAR(8), "
                    + "L_LINESTATUS VARCHAR(8), L_SHIPDATE DATE, L_COMMITDATE DATE, L_RECEIPTDATE DATE, "
                    + "L_SHIPMODE VARCHAR(16), L_SHIPINSTRUCT VARCHAR(32), L_SHIPCARRIER VARCHAR(32), "
                    + "L_COMMENT VARCHAR(128))");

    protected final Connection connection;

    protected JdbcDatabase(String url, String user, String password) throws SQLException {
        this.connection = DriverManager.getConnection(url, user, password);
    }

    protected abstract String createTable(String name, String columns);

    @Override
    public void load(TpcHDataset dataset) throws SQLException {
        for (String name : TpcHDataset.tableNames()) {
            try (Statement statement = connection.createStatement()) {
                statement.execute("DROP TABLE IF EXISTS " + name);
                statement.execute(createTable(name, ddlFor(name)));
            }
            List<Map<String, Object>> rows = dataset.table(name);
            if (rows.isEmpty()) {
                continue;
            }
            List<String> columns = new ArrayList<>(rows.get(0).keySet());
            String placeholders = String.join(",", java.util.Collections.nCopies(columns.size(), "?"));
            String insert = "INSERT INTO " + name + " (" + String.join(",", columns) + ") VALUES (" + placeholders + ")";
            try (PreparedStatement statement = connection.prepareStatement(insert)) {
                int count = 0;
                for (Map<String, Object> row : rows) {
                    for (int i = 0; i < columns.size(); i++) {
                        statement.setObject(i + 1, jdbcValue(row.get(columns.get(i))));
                    }
                    statement.addBatch();
                    if (++count % 500 == 0) {
                        statement.executeBatch();
                    }
                }
                statement.executeBatch();
            }
        }
    }

    @Override
    public List<Map<String, Object>> query(String sql) throws SQLException {
        List<Map<String, Object>> rows = new ArrayList<>();
        try (Statement statement = connection.createStatement();
             ResultSet result = statement.executeQuery(sql)) {
            ResultSetMetaData meta = result.getMetaData();
            int width = meta.getColumnCount();
            while (result.next()) {
                Map<String, Object> row = new LinkedHashMap<>();
                for (int i = 1; i <= width; i++) {
                    row.put(meta.getColumnLabel(i).toUpperCase(Locale.ROOT), normalize(result.getObject(i)));
                }
                rows.add(row);
            }
        }
        return rows;
    }

    java.sql.Connection connection() {
        return connection;
    }

    @Override
    public void close() throws SQLException {
        connection.close();
    }

    private static String ddlFor(String table) {
        for (String definition : DDL) {
            if (definition.startsWith(table + " ")) {
                return definition.substring(table.length()).trim();
            }
        }
        throw new IllegalArgumentException("No DDL for TPC-H table " + table);
    }

    private static Object jdbcValue(Object value) {
        if (value instanceof LocalDate date) {
            return Date.valueOf(date);
        }
        if (value instanceof Number number && !(value instanceof BigDecimal)) {
            return number.longValue();
        }
        return value;
    }

    private static Object normalize(Object value) {
        if (value instanceof java.sql.Date date) {
            return date.toLocalDate();
        }
        if (value instanceof java.sql.Timestamp timestamp) {
            return timestamp.toLocalDateTime().toLocalDate();
        }
        if (value instanceof Float number) {
            return Double.isFinite(number.doubleValue())
                    ? BigDecimal.valueOf(number.doubleValue()) : null;
        }
        if (value instanceof Double number) {
            return Double.isFinite(number) ? BigDecimal.valueOf(number) : null;
        }
        return value;
    }
}
