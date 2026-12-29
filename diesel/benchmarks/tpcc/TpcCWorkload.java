package diesel.benchmarks.tpcc;

import diesel.Database;
import diesel.IsolationLevel;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.util.ArrayList;
import java.util.EnumMap;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.UUID;

/**
 * Compact TPC-C OLTP workload for DieselDB (prompt4 #139).
 *
 * <p>The engine only supports single-column primary keys, so every TPC-C
 * relation uses a surrogate {@code LONG} key and keeps its natural key in
 * separate columns. Money is stored as {@code DECIMAL(12,2)} and all arithmetic
 * is evaluated in Java because the UPDATE parser accepts literals only.
 */
public final class TpcCWorkload {

    /** Result of a measured run: tpmC is the standard New-Order throughput metric. */
    public record TpcCResult(int warehouses, long transactions, long newOrders, double tpmC,
                             double elapsedSeconds, long failures,
                             Map<TpcCTransaction, Integer> perType, List<Long> latencyNanos) {

        public TpcCResult {
            latencyNanos = List.copyOf(latencyNanos);
        }

        /** 99th percentile of end-to-end transaction latency, in microseconds. */
        public double p99Micros() {
            if (latencyNanos.isEmpty()) {
                return 0;
            }
            List<Long> sorted = new ArrayList<>(latencyNanos);
            sorted.sort(Long::compareTo);
            int index = (int) Math.ceil(sorted.size() * 0.99) - 1;
            return sorted.get(Math.max(0, index)) / 1_000.0;
        }

        public double throughputPerSecond() {
            return elapsedSeconds > 0 ? transactions / elapsedSeconds : 0;
        }
    }

    private static final BigDecimal ONE = BigDecimal.ONE;

    private final Database db;
    private final TpcCConfig config;
    private final Map<Long, Long> districtIds = new HashMap<>();
    private final Map<String, List<Long>> customersByDistrict = new HashMap<>();
    private final Map<Long, Long> stockIds = new HashMap<>();
    private long nextSurrogate = 1;

    public TpcCWorkload(Database db, TpcCConfig config) {
        this.db = db;
        this.config = config;
    }

    public TpcCConfig config() {
        return config;
    }

    /** Creates the nine TPC-C tables (no indexes yet — they are built after loading). */
    public void createSchema() {
        List<String> ddl = List.of(
                "CREATE TABLE TPCC_ITEM (I_ID LONG PRIMARY KEY, I_NAME STRING, "
                        + "I_PRICE DECIMAL(10,2), I_DATA STRING)",
                "CREATE TABLE TPCC_WAREHOUSE (W_ID LONG PRIMARY KEY, W_NAME STRING, "
                        + "W_STREET_1 STRING, W_STREET_2 STRING, W_CITY STRING, W_STATE STRING, "
                        + "W_ZIP STRING, W_TAX DECIMAL(6,4), W_YTD DECIMAL(12,2))",
                "CREATE TABLE TPCC_DISTRICT (D_ID LONG PRIMARY KEY, D_W_ID LONG, D_LOCAL_ID LONG, "
                        + "D_NAME STRING, D_STREET_1 STRING, D_STREET_2 STRING, D_CITY STRING, "
                        + "D_STATE STRING, D_ZIP STRING, D_TAX DECIMAL(6,4), "
                        + "D_YTD DECIMAL(12,2), D_NEXT_O_ID LONG)",
                "CREATE TABLE TPCC_CUSTOMER (C_ID LONG PRIMARY KEY, C_W_ID LONG, C_D_ID LONG, "
                        + "C_FIRST STRING, C_MIDDLE STRING, C_LAST STRING, C_STREET_1 STRING, "
                        + "C_STREET_2 STRING, C_CITY STRING, C_STATE STRING, C_ZIP STRING, "
                        + "C_PHONE STRING, C_SINCE STRING, C_CREDIT STRING, "
                        + "C_DISCOUNT DECIMAL(4,4), C_YTD_PAYMENT DECIMAL(12,2), "
                        + "C_PAYMENT_CNT LONG, C_BALANCE DECIMAL(12,2))",
                "CREATE TABLE TPCC_HISTORY (H_ID LONG PRIMARY KEY, H_C_ID LONG, H_C_D_ID LONG, "
                        + "H_C_W_ID LONG, H_D_ID LONG, H_W_ID LONG, H_DATE STRING, "
                        + "H_AMOUNT DECIMAL(10,2), H_DATA STRING)",
                "CREATE TABLE TPCC_STOCK (S_ID LONG PRIMARY KEY, S_W_ID LONG, S_I_ID LONG, "
                        + "S_QUANTITY LONG, S_DIST_01 STRING, S_DIST_02 STRING, S_DIST_03 STRING, "
                        + "S_DIST_04 STRING, S_DIST_05 STRING, S_DIST_06 STRING, S_DIST_07 STRING, "
                        + "S_DIST_08 STRING, S_DIST_09 STRING, S_DIST_10 STRING, "
                        + "S_YTD LONG, S_ORDER_CNT LONG, S_REMOTE_CNT LONG, S_DATA STRING)",
                "CREATE TABLE TPCC_ORDERS (O_ID LONG PRIMARY KEY, O_W_ID LONG, O_D_ID LONG, "
                        + "O_C_ID LONG, O_LOCAL_ID LONG, O_ENTRY_D STRING, O_CARRIER_ID LONG, "
                        + "O_OL_CNT LONG, O_ALL_LOCAL LONG)",
                "CREATE TABLE TPCC_ORDER_LINE (OL_ID LONG PRIMARY KEY, OL_W_ID LONG, OL_D_ID LONG, "
                        + "OL_O_ID LONG, OL_LOCAL_O_ID LONG, OL_NUMBER LONG, OL_I_ID LONG, "
                        + "OL_DELIVERY_D STRING, OL_AMOUNT DECIMAL(10,2), OL_QUANTITY LONG, "
                        + "OL_DIST_INFO STRING)",
                "CREATE TABLE TPCC_NEW_ORDER (NO_ID LONG PRIMARY KEY, NO_W_ID LONG, NO_D_ID LONG, "
                        + "NO_O_ID LONG, NO_ORD_ID LONG)"
        );
        for (String sql : ddl) {
            db.executeQuery(sql, null);
        }
    }

    /** Loads the configured scale deterministically and then builds the lookup indexes. */
    public void loadData() {
        Random rnd = new Random(config.seed());
        nextSurrogate = 1;
        districtIds.clear();
        customersByDistrict.clear();
        stockIds.clear();

        loadItems(rnd);
        for (int w = 1; w <= config.warehouses(); w++) {
            loadWarehouse(w, rnd);
        }
        createLookupIndexes();
    }

    private void loadItems(Random rnd) {
        for (int i = 1; i <= config.items(); i++) {
            db.executeQuery("INSERT INTO TPCC_ITEM (I_ID, I_NAME, I_PRICE, I_DATA) VALUES ("
                    + i + ", 'item-" + i + "', " + money(BigDecimal.valueOf(1 + rnd.nextInt(100)))
                    + ", 'data-" + i + "')", null);
        }
    }

    private void loadWarehouse(int w, Random rnd) {
        db.executeQuery("INSERT INTO TPCC_WAREHOUSE (W_ID, W_NAME, W_STREET_1, W_STREET_2, "
                + "W_CITY, W_STATE, W_ZIP, W_TAX, W_YTD) VALUES (" + w + ", 'warehouse-" + w
                + "', 'street-1', 'street-2', 'city', 'ST', '00000', 0.1000, 0.00)", null);

        for (int d = 1; d <= config.districtsPerWarehouse(); d++) {
            loadDistrict(w, d);
        }
        loadStock(w, rnd);
    }

    private void loadDistrict(int w, int d) {
        long district = next();
        districtIds.put(districtKey(w, d), district);
        db.executeQuery("INSERT INTO TPCC_DISTRICT (D_ID, D_W_ID, D_LOCAL_ID, D_NAME, "
                + "D_STREET_1, D_STREET_2, D_CITY, D_STATE, D_ZIP, D_TAX, D_YTD, "
                + "D_NEXT_O_ID) VALUES (" + district + ", " + w + ", " + d
                + ", 'district-" + d + "', 'street-1', 'street-2', 'city', 'ST', "
                + "'00000', 0.1000, 0.00, 1)", null);

        List<Long> customerIds = new ArrayList<>();
        for (int c = 1; c <= config.customersPerDistrict(); c++) {
            long customer = next();
            customerIds.add(customer);
            db.executeQuery("INSERT INTO TPCC_CUSTOMER (C_ID, C_W_ID, C_D_ID, C_FIRST, "
                    + "C_MIDDLE, C_LAST, C_STREET_1, C_STREET_2, C_CITY, C_STATE, "
                    + "C_ZIP, C_PHONE, C_SINCE, C_CREDIT, C_DISCOUNT, C_YTD_PAYMENT, "
                    + "C_PAYMENT_CNT, C_BALANCE) VALUES (" + customer + ", " + w + ", "
                    + d + ", 'first-" + c + "', 'OE', 'last-" + c + "', 'street-1', "
                    + "'street-2', 'city', 'ST', '00000', '1234567890', '2026-01-01', "
                    + "'GC', 0.0500, 0.00, 0, -10.00)", null);
        }
        customersByDistrict.put(customerKey(w, d), customerIds);
    }

    private void loadStock(int w, Random rnd) {
        StringBuilder dist = new StringBuilder();
        for (int x = 1; x <= 10; x++) {
            if (x > 1) {
                dist.append(", ");
            }
            dist.append("S_DIST_").append(String.format("%02d", x));
        }
        for (int i = 1; i <= config.items(); i++) {
            long stock = next();
            stockIds.put(stockKey(w, i), stock);
            db.executeQuery("INSERT INTO TPCC_STOCK (S_ID, S_W_ID, S_I_ID, S_QUANTITY, "
                    + dist + ", S_YTD, S_ORDER_CNT, S_REMOTE_CNT, S_DATA) VALUES ("
                    + stock + ", " + w + ", " + i + ", " + (10 + rnd.nextInt(91))
                    + ", " + buildDistValues() + ", 0, 0, 0, 'stock-" + i + "')", null);
        }
    }

    private void createLookupIndexes() {
        for (String sql : List.of(
                "CREATE INDEX TPCC_IDX_DISTRICT ON TPCC_DISTRICT (D_W_ID, D_LOCAL_ID)",
                "CREATE INDEX TPCC_IDX_CUSTOMER ON TPCC_CUSTOMER (C_W_ID, C_D_ID)",
                "CREATE INDEX TPCC_IDX_STOCK ON TPCC_STOCK (S_W_ID, S_I_ID)",
                "CREATE INDEX TPCC_IDX_ORDER ON TPCC_ORDERS (O_W_ID, O_D_ID, O_C_ID)",
                "CREATE INDEX TPCC_IDX_NEWORDER ON TPCC_NEW_ORDER (NO_W_ID, NO_D_ID)",
                "CREATE INDEX TPCC_IDX_ORDERLINE ON TPCC_ORDER_LINE (OL_O_ID)")) {
            db.executeQuery(sql, null);
        }
    }

    private String buildDistValues() {
        StringBuilder sb = new StringBuilder();
        for (int x = 1; x <= 10; x++) {
            if (x > 1) {
                sb.append(", ");
            }
            sb.append("'dist-").append(x).append('\'');
        }
        return sb.toString();
    }

    /**
     * Executes {@code transactionCount} transactions using the standard TPC-C mix.
     * The timing window excludes schema creation and data loading.
     */
    public TpcCResult run(int transactionCount, IsolationLevel isolation) {
        Random rnd = new Random(config.seed() + 1);
        EnumMap<TpcCTransaction, Integer> perType = new EnumMap<>(TpcCTransaction.class);
        for (TpcCTransaction type : TpcCTransaction.values()) {
            perType.put(type, 0);
        }
        long newOrders = 0;
        long failures = 0;
        List<Long> latencyNanos = new ArrayList<>();
        long start = System.nanoTime();

        for (int i = 0; i < transactionCount; i++) {
            TpcCTransaction type = TpcCTransaction.fromRoll(rnd.nextInt(100));
            long txStart = System.nanoTime();
            UUID tx = db.beginTransaction(isolation);
            try {
                executeTransaction(type, tx, rnd);
                db.executeQuery("COMMIT", tx);
                latencyNanos.add(System.nanoTime() - txStart);
                perType.merge(type, 1, Integer::sum);
                if (type == TpcCTransaction.NEW_ORDER) {
                    newOrders++;
                }
            } catch (RuntimeException e) {
                failures++;
                rollbackQuietly(tx);
                latencyNanos.add(System.nanoTime() - txStart);
            }
        }

        double elapsedSeconds = (System.nanoTime() - start) / 1_000_000_000.0;
        double tpmC = elapsedSeconds > 0 ? newOrders * 60.0 / elapsedSeconds : 0;
        return new TpcCResult(config.warehouses(), transactionCount, newOrders, tpmC,
                elapsedSeconds, failures, Map.copyOf(perType), latencyNanos);
    }

    private void executeTransaction(TpcCTransaction type, UUID tx, Random rnd) {
        switch (type) {
            case NEW_ORDER -> newOrder(tx, rnd);
            case PAYMENT -> payment(tx, rnd);
            case ORDER_STATUS -> orderStatus(tx, rnd);
            case DELIVERY -> delivery(tx, rnd);
            case STOCK_LEVEL -> stockLevel(tx, rnd);
        }
    }

    private void rollbackQuietly(UUID tx) {
        try {
            db.executeQuery("ROLLBACK", tx);
        } catch (RuntimeException ignored) {
            // The transaction may already have been aborted by SSI.
        }
    }

    public TpcCResult run(int transactionCount) {
        return run(transactionCount, IsolationLevel.READ_COMMITTED);
    }

    private void newOrder(UUID tx, Random rnd) {
        int w = 1 + rnd.nextInt(config.warehouses());
        int d = 1 + rnd.nextInt(config.districtsPerWarehouse());
        long customer = randomCustomer(w, d, rnd);
        long district = districtIds.get(districtKey(w, d));

        Map<String, Object> warehouse = one("SELECT W_TAX FROM TPCC_WAREHOUSE WHERE W_ID = " + w, tx);
        Map<String, Object> districtRow = one("SELECT D_TAX, D_NEXT_O_ID FROM TPCC_DISTRICT "
                + "WHERE D_ID = " + district, tx);
        Map<String, Object> customerRow = one("SELECT C_DISCOUNT FROM TPCC_CUSTOMER "
                + "WHERE C_ID = " + customer, tx);
        if (warehouse == null || districtRow == null || customerRow == null) {
            throw new IllegalStateException("TPC-C seed data is missing");
        }

        BigDecimal wTax = decimal(value(warehouse, "W_TAX"));
        BigDecimal dTax = decimal(value(districtRow, "D_TAX"));
        BigDecimal discount = decimal(value(customerRow, "C_DISCOUNT"));
        long localOrderId = number(value(districtRow, "D_NEXT_O_ID"));
        long orderId = next();
        int lineCount = 3 + rnd.nextInt(3);
        BigDecimal total = BigDecimal.ZERO;

        for (int line = 1; line <= lineCount; line++) {
            int item = 1 + rnd.nextInt(config.items());
            long stock = stockIds.get(stockKey(w, item));
            Map<String, Object> stockRow = one("SELECT S_QUANTITY, S_YTD, S_ORDER_CNT, "
                    + "S_REMOTE_CNT FROM TPCC_STOCK WHERE S_ID = " + stock, tx);
            Map<String, Object> itemRow = one("SELECT I_PRICE FROM TPCC_ITEM WHERE I_ID = " + item, tx);
            if (stockRow == null || itemRow == null) {
                throw new IllegalStateException("TPC-C stock/item data is missing");
            }
            int ordered = 1 + rnd.nextInt(5);
            long oldQuantity = number(value(stockRow, "S_QUANTITY"));
            long newQuantity = oldQuantity >= ordered + 10 ? oldQuantity - ordered : oldQuantity + 91 - ordered;
            int remote = item > config.items() ? 1 : 0;
            long ytd = number(value(stockRow, "S_YTD"));
            long orderCount = number(value(stockRow, "S_ORDER_CNT"));
            long remoteCount = number(value(stockRow, "S_REMOTE_CNT"));
            db.executeQuery("UPDATE TPCC_STOCK SET S_QUANTITY = " + newQuantity + ", S_YTD = "
                    + (ytd + ordered) + ", S_ORDER_CNT = " + (orderCount + 1)
                    + ", S_REMOTE_CNT = " + (remoteCount + remote) + " WHERE S_ID = " + stock, tx);

            BigDecimal price = decimal(value(itemRow, "I_PRICE"));
            BigDecimal amount = BigDecimal.valueOf(ordered)
                    .multiply(price)
                    .multiply(ONE.subtract(discount))
                    .multiply(ONE.add(wTax).add(dTax))
                    .setScale(2, RoundingMode.HALF_UP);
            total = total.add(amount);

            db.executeQuery("INSERT INTO TPCC_ORDER_LINE (OL_ID, OL_W_ID, OL_D_ID, OL_O_ID, "
                    + "OL_LOCAL_O_ID, OL_NUMBER, OL_I_ID, OL_DELIVERY_D, OL_AMOUNT, OL_QUANTITY, "
                    + "OL_DIST_INFO) VALUES (" + next() + ", " + w + ", " + d + ", " + orderId
                    + ", " + localOrderId + ", " + line + ", " + item + ", '', " + money(amount)
                    + ", " + ordered + ", 'dist-" + (1 + rnd.nextInt(10)) + "')", tx);
        }

        db.executeQuery("UPDATE TPCC_DISTRICT SET D_NEXT_O_ID = " + (localOrderId + 1)
                + " WHERE D_ID = " + district, tx);
        db.executeQuery("INSERT INTO TPCC_ORDERS (O_ID, O_W_ID, O_D_ID, O_C_ID, O_LOCAL_ID, "
                + "O_ENTRY_D, O_CARRIER_ID, O_OL_CNT, O_ALL_LOCAL) VALUES (" + orderId + ", " + w
                + ", " + d + ", " + customer + ", " + localOrderId + ", '" + now()
                + "', 0, " + lineCount + ", 1)", tx);
        db.executeQuery("INSERT INTO TPCC_NEW_ORDER (NO_ID, NO_W_ID, NO_D_ID, NO_O_ID, NO_ORD_ID) "
                + "VALUES (" + next() + ", " + w + ", " + d + ", " + localOrderId + ", "
                + orderId + ")", tx);
    }

    private void payment(UUID tx, Random rnd) {
        int w = 1 + rnd.nextInt(config.warehouses());
        int d = 1 + rnd.nextInt(config.districtsPerWarehouse());
        long customer = randomCustomer(w, d, rnd);
        long district = districtIds.get(districtKey(w, d));
        BigDecimal amount = BigDecimal.valueOf(1 + rnd.nextInt(500));

        Map<String, Object> customerRow = one("SELECT C_BALANCE, C_YTD_PAYMENT, C_PAYMENT_CNT "
                + "FROM TPCC_CUSTOMER WHERE C_ID = " + customer, tx);
        Map<String, Object> warehouseRow = one("SELECT W_YTD FROM TPCC_WAREHOUSE WHERE W_ID = " + w, tx);
        Map<String, Object> districtRow = one("SELECT D_YTD FROM TPCC_DISTRICT WHERE D_ID = " + district, tx);

        db.executeQuery("UPDATE TPCC_CUSTOMER SET C_BALANCE = "
                + money(decimal(value(customerRow, "C_BALANCE")).subtract(amount))
                + ", C_YTD_PAYMENT = "
                + money(decimal(value(customerRow, "C_YTD_PAYMENT")).add(amount))
                + ", C_PAYMENT_CNT = " + (number(value(customerRow, "C_PAYMENT_CNT")) + 1)
                + " WHERE C_ID = " + customer, tx);
        db.executeQuery("UPDATE TPCC_WAREHOUSE SET W_YTD = "
                + money(decimal(value(warehouseRow, "W_YTD")).add(amount))
                + " WHERE W_ID = " + w, tx);
        db.executeQuery("UPDATE TPCC_DISTRICT SET D_YTD = "
                + money(decimal(value(districtRow, "D_YTD")).add(amount))
                + " WHERE D_ID = " + district, tx);
        db.executeQuery("INSERT INTO TPCC_HISTORY (H_ID, H_C_ID, H_C_D_ID, H_C_W_ID, H_D_ID, "
                + "H_W_ID, H_DATE, H_AMOUNT, H_DATA) VALUES (" + next() + ", " + customer + ", "
                + d + ", " + w + ", " + d + ", " + w + ", '" + now() + "', " + money(amount)
                + ", 'payment')", tx);
    }

    private void orderStatus(UUID tx, Random rnd) {
        int w = 1 + rnd.nextInt(config.warehouses());
        int d = 1 + rnd.nextInt(config.districtsPerWarehouse());
        long customer = randomCustomer(w, d, rnd);
        List<Map<String, Object>> orders = select("SELECT O_ID, O_LOCAL_ID FROM TPCC_ORDERS "
                + "WHERE O_W_ID = " + w + " AND O_D_ID = " + d + " AND O_C_ID = " + customer, tx);
        if (!orders.isEmpty()) {
            long latest = 0;
            long orderId = 0;
            for (Map<String, Object> row : orders) {
                long candidate = number(value(row, "O_LOCAL_ID"));
                if (candidate > latest) {
                    latest = candidate;
                    orderId = number(value(row, "O_ID"));
                }
            }
            select("SELECT OL_NUMBER, OL_I_ID, OL_QUANTITY, OL_AMOUNT FROM TPCC_ORDER_LINE "
                    + "WHERE OL_O_ID = " + orderId, tx);
        }
    }

    private void delivery(UUID tx, Random rnd) {
        int w = 1 + rnd.nextInt(config.warehouses());
        for (int d = 1; d <= config.districtsPerWarehouse(); d++) {
            Map<String, Object> newOrder = one("SELECT NO_ID, NO_O_ID, NO_ORD_ID "
                    + "FROM TPCC_NEW_ORDER WHERE NO_W_ID = " + w + " AND NO_D_ID = " + d, tx);
            if (newOrder == null) {
                continue;
            }
            long newOrderId = number(value(newOrder, "NO_ID"));
            long orderId = number(value(newOrder, "NO_ORD_ID"));
            db.executeQuery("DELETE FROM TPCC_NEW_ORDER WHERE NO_ID = " + newOrderId, tx);
            db.executeQuery("UPDATE TPCC_ORDERS SET O_CARRIER_ID = " + (1 + rnd.nextInt(10))
                    + " WHERE O_ID = " + orderId, tx);
            Map<String, Object> order = one("SELECT O_C_ID FROM TPCC_ORDERS WHERE O_ID = " + orderId, tx);
            if (order == null) {
                continue;
            }
            long customer = number(value(order, "O_C_ID"));
            List<Map<String, Object>> lines = select("SELECT OL_AMOUNT FROM TPCC_ORDER_LINE "
                    + "WHERE OL_O_ID = " + orderId, tx);
            BigDecimal sum = BigDecimal.ZERO;
            for (Map<String, Object> line : lines) {
                sum = sum.add(decimal(value(line, "OL_AMOUNT")));
            }
            Map<String, Object> customerRow = one("SELECT C_BALANCE FROM TPCC_CUSTOMER "
                    + "WHERE C_ID = " + customer, tx);
            db.executeQuery("UPDATE TPCC_CUSTOMER SET C_BALANCE = "
                    + money(decimal(value(customerRow, "C_BALANCE")).add(sum))
                    + " WHERE C_ID = " + customer, tx);
            db.executeQuery("UPDATE TPCC_ORDER_LINE SET OL_DELIVERY_D = '" + now()
                    + "' WHERE OL_O_ID = " + orderId, tx);
        }
    }

    private void stockLevel(UUID tx, Random rnd) {
        int w = 1 + rnd.nextInt(config.warehouses());
        int threshold = 10 + rnd.nextInt(11);
        List<Map<String, Object>> rows = select("SELECT S_QUANTITY FROM TPCC_STOCK "
                + "WHERE S_W_ID = " + w, tx);
        int low = 0;
        for (Map<String, Object> row : rows) {
            if (number(value(row, "S_QUANTITY")) < threshold) {
                low++;
            }
        }
    }

    private long randomCustomer(int w, int d, Random rnd) {
        List<Long> ids = customersByDistrict.get(customerKey(w, d));
        return ids.get(rnd.nextInt(ids.size()));
    }

    private long next() {
        return nextSurrogate++;
    }

    private static long districtKey(int w, int d) {
        return ((long) w << 32) | d;
    }

    private static String customerKey(int w, int d) {
        return w + ":" + d;
    }

    private static long stockKey(int w, int i) {
        return ((long) w << 32) | i;
    }

    private static String now() {
        return Long.toString(System.currentTimeMillis());
    }

    @SuppressWarnings("unchecked")
    private List<Map<String, Object>> select(String sql, UUID tx) {
        Object result = db.executeQuery(sql, tx);
        if (result == null) {
            return List.of();
        }
        return (List<Map<String, Object>>) result;
    }

    private Map<String, Object> one(String sql, UUID tx) {
        List<Map<String, Object>> rows = select(sql, tx);
        return rows.isEmpty() ? null : rows.get(0);
    }

    private static Object value(Map<String, Object> row, String column) {
        // Prompt 50 (java:S2259): one() may return null when no row matches.
        if (row == null) {
            return null;
        }
        Object direct = row.get(column);
        if (direct != null) {
            return direct;
        }
        for (Map.Entry<String, Object> entry : row.entrySet()) {
            String key = entry.getKey();
            if (key.equalsIgnoreCase(column) || key.endsWith("." + column)
                    || key.endsWith("." + column.toLowerCase())) {
                return entry.getValue();
            }
        }
        return null;
    }

    private static long number(Object value) {
        if (value == null) {
            throw new IllegalStateException("Missing numeric TPC-C column");
        }
        if (value instanceof Number n) {
            return n.longValue();
        }
        return Long.parseLong(String.valueOf(value).trim());
    }

    private static BigDecimal decimal(Object value) {
        if (value == null) {
            throw new IllegalStateException("Missing decimal TPC-C column");
        }
        if (value instanceof BigDecimal d) {
            return d;
        }
        return new BigDecimal(String.valueOf(value).trim());
    }

    private static String money(BigDecimal value) {
        return value.setScale(2, RoundingMode.HALF_UP).toPlainString();
    }
}
