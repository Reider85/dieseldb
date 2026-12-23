package diesel.benchmarks.tpch;

import diesel.Database;

import java.math.BigDecimal;
import java.time.LocalDate;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Random;
import java.util.function.BiConsumer;
import java.util.function.Consumer;

/** Deterministic TPC-H data generation, schema creation and bulk loading. */
public final class TpcHDataGenerator {

    private static final String[] REGIONS = {"AFRICA", "AMERICA", "ASIA", "EUROPE", "MIDDLE EAST"};

    private static final String TABLE_NATION = "NATION";

    private static final String[] NATIONS = {
            "ALGERIA", "ARGENTINA", "BRAZIL", "CANADA", "EGYPT",
            "ETHIOPIA", "FRANCE", "GERMANY", "INDIA", "INDONESIA",
            "IRAN", "IRAQ", "JAPAN", "JORDAN", "KENYA",
            "MOROCCO", "MOZAMBIQUE", "PERU", "CHINA", "ROMANIA",
            "SAUDI ARABIA", "THAILAND", "TURKEY", "UNITED STATES", "VIETNAM"
    };

    private static final int[] NATION_REGIONS = {
            0, 1, 1, 1, 0, 0, 3, 3, 2, 2, 4, 4, 2, 4, 0,
            0, 0, 1, 2, 3, 4, 2, 4, 1, 2
    };

    private static final String[] COLORS = {
            "green", "forest", "red", "blue", "brown", "yellow", "violet", "azure",
            "ivory", "black", "white", "pink", "khaki", "tan", "cyan", "magenta",
            "golden", "salmon", "olive", "navy", "teal", "grey", "coral", "maroon"
    };

    private static final String[] TYPE_SIZES = {
            "STANDARD", "ECONOMY", "PROMO", "SMALL", "MEDIUM", "LARGE", "LARGE"
    };
    private static final String[] TYPE_FINISHES = {"ANODIZED", "BURNISHED", "BRUSHED", "POLISHED"};
    private static final String[] TYPE_MATERIALS = {"STEEL", "BRASS", "NICKEL", "TIN", "COPPER"};

    private static final String[] CONTAINERS = {
            "SM CASE", "SM BOX", "SM PACK", "SM PKG", "MED BAG", "MED BOX", "MED PKG",
            "MED PACK", "LG CASE", "LG BOX", "LG PACK", "LG PKG", "JAR", "CAN", "DRUM"
    };

    private static final String[] MARKET_SEGMENTS = {
            "BUILDING", "AUTOMOBILE", "MACHINERY", "FURNITURE", "HOUSEHOLD"
    };
    private static final String[] PHONE_CODES = {
            "13", "31", "23", "29", "30", "18", "17", "11", "14", "21",
            "41", "45", "32", "39", "35", "20", "37", "28", "25", "12"
    };
    private static final String[] ORDER_PRIORITIES = {
            "1-URGENT", "2-HIGH", "3-MEDIUM", "4-NOT SPECIFIED", "5-LOW"
    };
    private static final String[] RETURN_FLAGS = {"A", "N", "R"};
    private static final String[] LINE_STATUSES = {"F", "O"};
    private static final String[] SHIP_MODES = {
            "MAIL", "SHIP", "AIR", "AIR REG", "TRUCK", "RAIL", "REG AIR"
    };
    private static final String[] SHIP_INSTRUCTS = {
            "DELIVER IN PERSON", "COLLECT COD", "NONE", "TAKE BACK RETURN"
    };

    private static final LocalDate ORDER_START = LocalDate.of(1992, 1, 1);
    private static final LocalDate ORDER_END = LocalDate.of(1997, 9, 30);
    private static final int MAX_CHUNK = 50_000;

    private TpcHDataGenerator() {
    }

    /** Materializes the whole dataset; only for the small CI correctness scale. */
    public static TpcHDataset generate(TpcHConfig config) {
        Map<String, List<Map<String, Object>>> tables = new LinkedHashMap<>();
        for (String name : TpcHDataset.tableNames()) {
            tables.put(name, new ArrayList<>());
        }
        stream(config, (table, row) -> tables.get(table).add(row));
        return new TpcHDataset(tables);
    }

    /** Streams all eight tables in fixed order without retaining rows in memory. */
    public static void stream(TpcHConfig config, BiConsumer<String, Map<String, Object>> consumer) {
        Random rnd = new Random(config.seed());
        int nationCount = (int) config.expectedRows(TABLE_NATION);
        int regionCount = (int) config.expectedRows("REGION");
        int partCount = (int) config.expectedRows("PART");
        int supplierCount = (int) config.expectedRows("SUPPLIER");
        int customerCount = (int) config.expectedRows("CUSTOMER");
        int orderCount = (int) config.expectedRows("ORDERS");
        int lineCount = (int) config.expectedRows("LINEITEM");
        int partsuppCount = partCount * 4;

        emit("REGION", regions(rnd, regionCount), consumer);
        emit(TABLE_NATION, nations(rnd, nationCount), consumer);
        emit("PART", parts(rnd, partCount), consumer);
        emit("SUPPLIER", suppliers(rnd, supplierCount), consumer);
        partsupp(rnd, partCount, supplierCount, consumer);
        emit("CUSTOMER", customers(rnd, customerCount), consumer);
        emit("ORDERS", orders(rnd, orderCount, customerCount), consumer);
        lineitems(rnd, lineCount, orderCount, partsuppCount, supplierCount, consumer);
    }

    private static void emit(String table, List<Map<String, Object>> rows,
                             BiConsumer<String, Map<String, Object>> consumer) {
        for (Map<String, Object> row : rows) {
            consumer.accept(table, row);
        }
    }

    public static void createSchema(diesel.Database db) {
        List<String> ddl = List.of(
                "CREATE TABLE REGION (R_REGIONKEY LONG PRIMARY KEY, R_NAME STRING, R_COMMENT STRING)",
                "CREATE TABLE NATION (N_NATIONKEY LONG PRIMARY KEY, N_NAME STRING, "
                        + "N_REGIONKEY LONG, N_COMMENT STRING)",
                "CREATE TABLE PART (P_PARTKEY LONG PRIMARY KEY, P_NAME STRING, P_MFGR STRING, "
                        + "P_BRAND STRING, P_TYPE STRING, P_SIZE LONG, P_CONTAINER STRING, "
                        + "P_RETAILPRICE DECIMAL(12,2), P_COMMENT STRING)",
                "CREATE TABLE SUPPLIER (S_SUPPKEY LONG PRIMARY KEY, S_NAME STRING, S_ADDRESS STRING, "
                        + "S_NATIONKEY LONG, S_PHONE STRING, S_ACCTBAL DECIMAL(12,2), S_COMMENT STRING)",
                "CREATE TABLE PARTSUPP (PS_ID LONG PRIMARY KEY, PS_PARTKEY LONG, PS_SUPPKEY LONG, "
                        + "PS_AVAILQTY LONG, PS_SUPPLYCOST DECIMAL(12,2), PS_COMMENT STRING)",
                "CREATE TABLE CUSTOMER (C_CUSTKEY LONG PRIMARY KEY, C_NAME STRING, C_ADDRESS STRING, "
                        + "C_NATIONKEY LONG, C_PHONE STRING, C_ACCTBAL DECIMAL(12,2), "
                        + "C_MKTSEGMENT STRING, C_COMMENT STRING)",
                "CREATE TABLE ORDERS (O_ORDERKEY LONG PRIMARY KEY, O_CUSTKEY LONG, O_ORDERSTATUS STRING, "
                        + "O_TOTALPRICE DECIMAL(12,2), O_ORDERDATE DATE, O_ORDERPRIORITY STRING, "
                        + "O_CLERK STRING, O_SHIPPRIORITY LONG, O_COMMENT STRING)",
                "CREATE TABLE LINEITEM (L_ID LONG PRIMARY KEY, L_ORDERKEY LONG, L_PARTKEY LONG, "
                        + "L_SUPPKEY LONG, L_LINENUMBER LONG, L_QUANTITY LONG, "
                        + "L_EXTENDEDPRICE DECIMAL(12,2), L_DISCOUNT DECIMAL(12,2), "
                        + "L_TAX DECIMAL(12,2), L_RETURNFLAG STRING, L_LINESTATUS STRING, "
                        + "L_SHIPDATE DATE, L_COMMITDATE DATE, L_RECEIPTDATE DATE, "
                        + "L_SHIPMODE STRING, L_SHIPINSTRUCT STRING, L_SHIPCARRIER STRING, "
                        + "L_COMMENT STRING)"
        );
        for (String sql : ddl) {
            db.executeQuery(sql, null);
        }
    }

    public static void load(diesel.Database db, TpcHDataset dataset) {
        for (Map.Entry<String, List<Map<String, Object>>> e : dataset.tables().entrySet()) {
            List<Map<String, Object>> rows = e.getValue();
            for (int from = 0; from < rows.size(); from += MAX_CHUNK) {
                int to = Math.min(rows.size(), from + MAX_CHUNK);
                db.getTable(e.getKey()).bulkInsert(rows.subList(from, to));
            }
        }
    }

    private static List<Map<String, Object>> regions(Random rnd, int count) {
        List<Map<String, Object>> rows = new ArrayList<>(count);
        for (int i = 0; i < count; i++) {
            rows.add(row(
                    "R_REGIONKEY", (long) i,
                    "R_NAME", REGIONS[i % REGIONS.length],
                    "R_COMMENT", "region-" + i));
        }
        return rows;
    }

    private static List<Map<String, Object>> nations(Random rnd, int count) {
        List<Map<String, Object>> rows = new ArrayList<>(count);
        for (int i = 0; i < count; i++) {
            int region = i < NATIONS.length ? NATION_REGIONS[i] : i % REGIONS.length;
            rows.add(row(
                    "N_NATIONKEY", (long) i,
                    "N_NAME", i < NATIONS.length ? NATIONS[i] : TABLE_NATION + i,
                    "N_REGIONKEY", (long) region,
                    "N_COMMENT", "nation-" + i));
        }
        return rows;
    }

    private static List<Map<String, Object>> parts(Random rnd, int count) {
        List<Map<String, Object>> rows = new ArrayList<>(count);
        for (int i = 1; i <= count; i++) {
            String color = COLORS[rnd.nextInt(COLORS.length)];
            String type = pick(rnd, TYPE_SIZES) + " " + pick(rnd, TYPE_FINISHES)
                    + " " + pick(rnd, TYPE_MATERIALS);
            rows.add(row(
                    "P_PARTKEY", (long) i,
                    "P_NAME", color + " " + suffix(rnd),
                    "P_MFGR", "Manufacturer#" + (1 + rnd.nextInt(5)),
                    "P_BRAND", "Brand#" + (1 + rnd.nextInt(5)) + (1 + rnd.nextInt(5)),
                    "P_TYPE", type,
                    "P_SIZE", (long) (1 + rnd.nextInt(50)),
                    "P_CONTAINER", pick(rnd, CONTAINERS),
                    "P_RETAILPRICE", money(rnd.nextInt(200_000) + 100),
                    "P_COMMENT", "part-" + i));
        }
        return rows;
    }

    private static List<Map<String, Object>> suppliers(Random rnd, int count) {
        List<Map<String, Object>> rows = new ArrayList<>(count);
        for (int i = 1; i <= count; i++) {
            String comment = rnd.nextInt(10) == 0
                    ? "Customer Complaints about supplier " + i : "supplier-" + i;
            rows.add(row(
                    "S_SUPPKEY", (long) i,
                    "S_NAME", String.format(Locale.ROOT, "Supplier#%09d", i),
                    "S_ADDRESS", "address-" + i,
                    "S_NATIONKEY", (long) rnd.nextInt(NATIONS.length),
                    "S_PHONE", "27-555-01-" + String.format(Locale.ROOT, "%04d", i % 10000),
                    "S_ACCTBAL", signedMoney(rnd.nextInt(20_000) - 5_000),
                    "S_COMMENT", comment));
        }
        return rows;
    }

    private static void partsupp(Random rnd, int partCount, int supplierCount,
                                 BiConsumer<String, Map<String, Object>> consumer) {
        int suppliers = Math.max(1, supplierCount);
        long id = 1;
        for (int part = 1; part <= partCount; part++) {
            for (int j = 0; j < 4; j++) {
                long supplier = 1 + (((long) (part - 1) * 4 + j) % suppliers);
                long availQty = 1L + rnd.nextInt(5000);
                BigDecimal cost = money(rnd.nextInt(100_000) + 100);
                consumer.accept("PARTSUPP", row(
                        "PS_ID", id++,
                        "PS_PARTKEY", (long) part,
                        "PS_SUPPKEY", supplier,
                        "PS_AVAILQTY", availQty,
                        "PS_SUPPLYCOST", cost,
                        "PS_COMMENT", "partsupp-" + part + "-" + supplier));
            }
        }
    }

    private static List<Map<String, Object>> customers(Random rnd, int count) {
        List<Map<String, Object>> rows = new ArrayList<>(count);
        for (int i = 1; i <= count; i++) {
            String code = PHONE_CODES[rnd.nextInt(PHONE_CODES.length)];
            rows.add(row(
                    "C_CUSTKEY", (long) i,
                    "C_NAME", String.format(Locale.ROOT, "Customer#%09d", i),
                    "C_ADDRESS", "address-" + i,
                    "C_NATIONKEY", (long) rnd.nextInt(NATIONS.length),
                    "C_PHONE", code + "-555-01-" + String.format(Locale.ROOT, "%04d", i % 10000),
                    "C_ACCTBAL", signedMoney(rnd.nextInt(20_000) - 5_000),
                    "C_MKTSEGMENT", pick(rnd, MARKET_SEGMENTS),
                    "C_COMMENT", "customer-" + i));
        }
        return rows;
    }

    private static List<Map<String, Object>> orders(Random rnd, int count, int customerCount) {
        List<Map<String, Object>> rows = new ArrayList<>(count);
        int span = (int) ChronoUnit.DAYS.between(ORDER_START, ORDER_END);
        for (int i = 1; i <= count; i++) {
            LocalDate orderDate = ORDER_START.plusDays(rnd.nextInt(span + 1));
            String comment = rnd.nextInt(10) == 0
                    ? "special requests for order " + i : "order-" + i;
            rows.add(row(
                    "O_ORDERKEY", (long) i,
                    "O_CUSTKEY", 1L + rnd.nextInt(Math.max(1, customerCount)),
                    "O_ORDERSTATUS", rnd.nextInt(10) == 0 ? "O" : "F",
                    "O_TOTALPRICE", money(rnd.nextInt(500_000) + 1000),
                    "O_ORDERDATE", orderDate,
                    "O_ORDERPRIORITY", pick(rnd, ORDER_PRIORITIES),
                    "O_CLERK", "Clerk#" + (1 + rnd.nextInt(10)),
                    "O_SHIPPRIORITY", (long) rnd.nextInt(10),
                    "O_COMMENT", comment));
        }
        return rows;
    }

    private static void lineitems(Random rnd, int count, int orderCount, int partsuppCount,
                                  int supplierCount, BiConsumer<String, Map<String, Object>> consumer) {
        int[] lineNumbers = new int[orderCount + 1];
        int span = (int) ChronoUnit.DAYS.between(ORDER_START, ORDER_END);
        int suppliers = Math.max(1, supplierCount);
        for (int i = 1; i <= count; i++) {
            long orderKey = 1L + (i % orderCount);
            int psIndex = rnd.nextInt(partsuppCount);
            long partKey = psIndex / 4L + 1;
            long suppKey = 1 + (psIndex % suppliers);
            LocalDate orderDate = ORDER_START.plusDays(rnd.nextInt(span + 1));
            LocalDate shipDate = orderDate.plusDays(1 + rnd.nextInt(15));
            LocalDate commitDate = orderDate.plusDays(16 + rnd.nextInt(30));
            LocalDate receiptDate = orderDate.plusDays(46 + rnd.nextInt(45));
            consumer.accept("LINEITEM", row(
                    "L_ID", (long) i,
                    "L_ORDERKEY", orderKey,
                    "L_PARTKEY", partKey,
                    "L_SUPPKEY", suppKey,
                    "L_LINENUMBER", (long) ++lineNumbers[(int) orderKey],
                    "L_QUANTITY", (long) (1 + rnd.nextInt(50)),
                    "L_EXTENDEDPRICE", money(rnd.nextInt(100_000) + 100),
                    "L_DISCOUNT", money(rnd.nextInt(11)),
                    "L_TAX", money(rnd.nextInt(9)),
                    "L_RETURNFLAG", pick(rnd, RETURN_FLAGS),
                    "L_LINESTATUS", pick(rnd, LINE_STATUSES),
                    "L_SHIPDATE", shipDate,
                    "L_COMMITDATE", commitDate,
                    "L_RECEIPTDATE", receiptDate,
                    "L_SHIPMODE", pick(rnd, SHIP_MODES),
                    "L_SHIPINSTRUCT", pick(rnd, SHIP_INSTRUCTS),
                    "L_SHIPCARRIER", "CARRIER" + (1 + rnd.nextInt(10)),
                    "L_COMMENT", "line-" + i));
        }
    }

    private static String pick(Random rnd, String[] values) {
        return values[rnd.nextInt(values.length)];
    }

    private static String suffix(Random rnd) {
        return pick(rnd, TYPE_FINISHES).toLowerCase(Locale.ROOT) + " "
                + pick(rnd, TYPE_MATERIALS).toLowerCase(Locale.ROOT);
    }

    private static BigDecimal money(int cents) {
        return BigDecimal.valueOf(cents).movePointLeft(2);
    }

    private static BigDecimal signedMoney(int cents) {
        return money(cents);
    }

    private static Map<String, Object> row(Object... keyValues) {
        LinkedHashMap<String, Object> row = new LinkedHashMap<>();
        for (int i = 0; i < keyValues.length; i += 2) {
            row.put((String) keyValues[i], keyValues[i + 1]);
        }
        return row;
    }
}
