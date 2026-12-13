package diesel.benchmarks.compare;

import diesel.benchmarks.tpcc.TpcCConfig;
import diesel.benchmarks.tpcc.TpcCTransaction;

import java.math.BigDecimal;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;

/**
 * Compact JDBC implementation of the five TPC-C transaction types used for the
 * cross-engine tpmC comparison. The schema keeps only columns those transactions
 * touch; ClickHouse is excluded because it has no OLTP transactions.
 */
final class ExternalTpcCWorkload {

    record Result(double tpmC, double elapsedSeconds, long newOrders, long failures,
                  double p99Micros, long transactions) {
    }

    private static final List<String> DDL = List.of(
            "TPCC_ITEM (I_ID BIGINT PRIMARY KEY, I_NAME VARCHAR(64), I_PRICE DECIMAL(10,2))",
            "TPCC_WAREHOUSE (W_ID BIGINT PRIMARY KEY, W_TAX DECIMAL(6,4))",
            "TPCC_DISTRICT (D_ID BIGINT PRIMARY KEY, D_W_ID BIGINT, D_TAX DECIMAL(6,4), D_NEXT_O_ID BIGINT)",
            "TPCC_CUSTOMER (C_ID BIGINT PRIMARY KEY, C_W_ID BIGINT, C_D_ID BIGINT, "
                    + "C_BALANCE DECIMAL(12,2), C_PAYMENT_CNT BIGINT)",
            "TPCC_STOCK (S_ID BIGINT PRIMARY KEY, S_W_ID BIGINT, S_I_ID BIGINT, S_QUANTITY BIGINT)",
            "TPCC_ORDERS (O_ID BIGINT PRIMARY KEY, O_W_ID BIGINT, O_D_ID BIGINT, O_C_ID BIGINT, "
                    + "O_CARRIER_ID BIGINT, O_OL_CNT BIGINT)",
            "TPCC_ORDER_LINE (OL_ID BIGINT PRIMARY KEY, OL_O_ID BIGINT, OL_I_ID BIGINT, "
                    + "OL_AMOUNT DECIMAL(10,2), OL_QUANTITY BIGINT)",
            "TPCC_NEW_ORDER (NO_ID BIGINT PRIMARY KEY, NO_O_ID BIGINT)",
            "TPCC_HISTORY (H_ID BIGINT PRIMARY KEY, H_C_ID BIGINT, H_AMOUNT DECIMAL(10,2))");

    private final Connection connection;
    private final TpcCConfig config;
    private long nextOrderId = 1;
    private long nextLineId = 1;
    private long nextHistoryId = 1;

    ExternalTpcCWorkload(Connection connection, TpcCConfig config) {
        this.connection = connection;
        this.config = config;
    }

    void load() throws SQLException {
        boolean autoCommit = connection.getAutoCommit();
        connection.setAutoCommit(true);
        try (Statement statement = connection.createStatement()) {
            for (String table : List.of("TPCC_HISTORY", "TPCC_NEW_ORDER", "TPCC_ORDER_LINE",
                    "TPCC_ORDERS", "TPCC_STOCK", "TPCC_CUSTOMER", "TPCC_DISTRICT",
                    "TPCC_WAREHOUSE", "TPCC_ITEM")) {
                statement.execute("DROP TABLE IF EXISTS " + table);
            }
            for (String definition : DDL) {
                statement.execute("CREATE TABLE " + definition);
            }
            try (PreparedStatement item = connection.prepareStatement(
                    "INSERT INTO TPCC_ITEM VALUES (?, ?, ?)")) {
                for (int i = 1; i <= config.items(); i++) {
                    item.setLong(1, i);
                    item.setString(2, "item-" + i);
                    item.setBigDecimal(3, BigDecimal.valueOf(i));
                    item.addBatch();
                }
                item.executeBatch();
            }
            long id = 1;
            try (PreparedStatement warehouse = connection.prepareStatement("INSERT INTO TPCC_WAREHOUSE VALUES (?, ?)");
                 PreparedStatement district = connection.prepareStatement("INSERT INTO TPCC_DISTRICT VALUES (?, ?, ?, ?)");
                 PreparedStatement customer = connection.prepareStatement("INSERT INTO TPCC_CUSTOMER VALUES (?, ?, ?, ?, ?, ?)");
                 PreparedStatement stock = connection.prepareStatement("INSERT INTO TPCC_STOCK VALUES (?, ?, ?, ?)")) {
                for (int w = 1; w <= config.warehouses(); w++) {
                    warehouse.setLong(1, w);
                    warehouse.setBigDecimal(2, new BigDecimal("0.1000"));
                    warehouse.addBatch();
                    for (int d = 1; d <= config.districtsPerWarehouse(); d++) {
                        district.setLong(1, id++);
                        district.setLong(2, w);
                        district.setBigDecimal(3, new BigDecimal("0.1000"));
                        district.setLong(4, 1);
                        district.addBatch();
                        for (int c = 1; c <= config.customersPerDistrict(); c++) {
                            customer.setLong(1, id++);
                            customer.setLong(2, w);
                            customer.setLong(3, d);
                            customer.setBigDecimal(4, new BigDecimal("-10.00"));
                            customer.setLong(5, 0);
                            customer.addBatch();
                        }
                    }
                    for (int i = 1; i <= config.items(); i++) {
                        stock.setLong(1, id++);
                        stock.setLong(2, w);
                        stock.setLong(3, i);
                        stock.setLong(4, 10 + i);
                        stock.addBatch();
                    }
                }
                warehouse.executeBatch();
                district.executeBatch();
                customer.executeBatch();
                stock.executeBatch();
            }
        } finally {
            connection.setAutoCommit(autoCommit);
        }
    }

    Result run(int transactions) throws SQLException {
        Random rnd = new Random(config.seed() + 1);
        boolean autoCommit = connection.getAutoCommit();
        connection.setAutoCommit(false);
        List<Long> latencies = new ArrayList<>();
        long newOrders = 0;
        long failures = 0;
        long start = System.nanoTime();
        try {
            for (int i = 0; i < transactions; i++) {
                long txStart = System.nanoTime();
                TpcCTransaction type = TpcCTransaction.fromRoll(rnd.nextInt(100));
                try {
                    switch (type) {
                        case NEW_ORDER -> newOrder(rnd);
                        case PAYMENT -> payment(rnd);
                        case ORDER_STATUS -> orderStatus(rnd);
                        case DELIVERY -> delivery(rnd);
                        case STOCK_LEVEL -> stockLevel(rnd);
                    }
                    connection.commit();
                    if (type == TpcCTransaction.NEW_ORDER) {
                        newOrders++;
                    }
                } catch (SQLException e) {
                    failures++;
                    connection.rollback();
                }
                latencies.add(System.nanoTime() - txStart);
            }
        } finally {
            connection.setAutoCommit(autoCommit);
        }
        double elapsed = (System.nanoTime() - start) / 1_000_000_000.0;
        latencies.sort(Long::compareTo);
        int p99Index = Math.max(0, (int) Math.ceil(latencies.size() * 0.99) - 1);
        return new Result(elapsed > 0 ? newOrders * 60.0 / elapsed : 0, elapsed, newOrders,
                failures, latencies.isEmpty() ? 0 : latencies.get(p99Index) / 1_000.0, transactions);
    }

    private void newOrder(Random rnd) throws SQLException {
        int w = 1 + rnd.nextInt(config.warehouses());
        int d = 1 + rnd.nextInt(config.districtsPerWarehouse());
        int c = 1 + rnd.nextInt(config.customersPerDistrict() * config.warehouses()
                * config.districtsPerWarehouse());
        long orderId = nextOrderId++;
        try (PreparedStatement order = connection.prepareStatement(
                "INSERT INTO TPCC_ORDERS VALUES (?, ?, ?, ?, ?, ?)")) {
            order.setLong(1, orderId);
            order.setLong(2, w);
            order.setLong(3, d);
            order.setLong(4, c);
            order.setLong(5, 0);
            order.setLong(6, 5);
            order.executeUpdate();
        }
        try (PreparedStatement line = connection.prepareStatement(
                "INSERT INTO TPCC_ORDER_LINE VALUES (?, ?, ?, ?, ?)");
             PreparedStatement stock = connection.prepareStatement(
                     "UPDATE TPCC_STOCK SET S_QUANTITY = S_QUANTITY - ? WHERE S_W_ID = ? AND S_I_ID = ?")) {
            for (int i = 1; i <= 5; i++) {
                int item = 1 + rnd.nextInt(config.items());
                line.setLong(1, nextLineId++);
                line.setLong(2, orderId);
                line.setLong(3, item);
                line.setBigDecimal(4, BigDecimal.valueOf(item));
                line.setLong(5, 1);
                line.addBatch();
                stock.setLong(1, 1);
                stock.setLong(2, w);
                stock.setLong(3, item);
                stock.addBatch();
            }
            line.executeBatch();
            stock.executeBatch();
        }
        try (PreparedStatement newOrder = connection.prepareStatement(
                "INSERT INTO TPCC_NEW_ORDER VALUES (?, ?)")) {
            newOrder.setLong(1, orderId);
            newOrder.setLong(2, orderId);
            newOrder.executeUpdate();
        }
    }

    private void payment(Random rnd) throws SQLException {
        long customer = 1 + rnd.nextInt(config.customersPerDistrict() * config.warehouses()
                * config.districtsPerWarehouse());
        try (PreparedStatement update = connection.prepareStatement(
                "UPDATE TPCC_CUSTOMER SET C_BALANCE = C_BALANCE - 10.00, "
                        + "C_PAYMENT_CNT = C_PAYMENT_CNT + 1 WHERE C_ID = ?")) {
            update.setLong(1, customer);
            update.executeUpdate();
        }
        try (PreparedStatement history = connection.prepareStatement(
                "INSERT INTO TPCC_HISTORY VALUES (?, ?, ?)")) {
            history.setLong(1, nextHistoryId++);
            history.setLong(2, customer);
            history.setBigDecimal(3, new BigDecimal("10.00"));
            history.executeUpdate();
        }
    }

    private void orderStatus(Random rnd) throws SQLException {
        long customer = 1 + rnd.nextInt(config.customersPerDistrict() * config.warehouses()
                * config.districtsPerWarehouse());
        try (PreparedStatement query = connection.prepareStatement(
                "SELECT O_ID FROM TPCC_ORDERS WHERE O_C_ID = ? ORDER BY O_ID DESC FETCH FIRST 1 ROW ONLY")) {
            query.setLong(1, customer);
            try (ResultSet result = query.executeQuery()) {
                while (result.next()) {
                    result.getLong(1);
                }
            }
        } catch (SQLException unsupportedFetch) {
            try (PreparedStatement fallback = connection.prepareStatement(
                    "SELECT O_ID FROM TPCC_ORDERS WHERE O_C_ID = ? ORDER BY O_ID DESC LIMIT 1")) {
                fallback.setLong(1, customer);
                try (ResultSet result = fallback.executeQuery()) {
                    while (result.next()) {
                        result.getLong(1);
                    }
                }
            }
        }
    }

    private void delivery(Random rnd) throws SQLException {
        long order = 1 + rnd.nextInt(Math.max(1, (int) nextOrderId - 1));
        try (PreparedStatement update = connection.prepareStatement(
                "UPDATE TPCC_ORDERS SET O_CARRIER_ID = 1 WHERE O_ID = ?")) {
            update.setLong(1, order);
            update.executeUpdate();
        }
        try (PreparedStatement delete = connection.prepareStatement(
                "DELETE FROM TPCC_NEW_ORDER WHERE NO_O_ID = ?")) {
            delete.setLong(1, order);
            delete.executeUpdate();
        }
    }

    private void stockLevel(Random rnd) throws SQLException {
        int w = 1 + rnd.nextInt(config.warehouses());
        try (PreparedStatement query = connection.prepareStatement(
                "SELECT COUNT(*) FROM TPCC_STOCK WHERE S_W_ID = ? AND S_QUANTITY < 10")) {
            query.setLong(1, w);
            try (ResultSet result = query.executeQuery()) {
                if (result.next()) {
                    result.getLong(1);
                }
            }
        }
    }

}
