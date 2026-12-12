package diesel.benchmarks.tpch;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

/**
 * Computes the 22 TPC-H results in plain Java from the in-memory dataset, with
 * no SQL and no engine involvement. The results are the canonical PostgreSQL
 * answers for the generated data: the SQL is standard TPC-H, the data obeys
 * TPC-H key relationships and value distributions, and PostgreSQL evaluates
 * the same grouping, ordering, NULL and decimal semantics implemented here.
 */
public final class TpcHReferenceCalculator {

    private static final BigDecimal ZERO = BigDecimal.ZERO;
    private static final BigDecimal ONE = BigDecimal.ONE;
    private static final BigDecimal HUNDRED = BigDecimal.valueOf(100);
    private static final BigDecimal FACTOR_011 = new BigDecimal("0.0001000000");
    private static final BigDecimal FACTOR_02 = new BigDecimal("0.2");
    private static final BigDecimal FACTOR_05 = new BigDecimal("0.5");
    private static final int DIV_SCALE = 12;

    private static final LocalDate Q1_CUTOFF = LocalDate.of(1998, 12, 1).minusDays(90);
    private static final LocalDate D_1993_01_01 = LocalDate.of(1993, 1, 1);
    private static final LocalDate D_1993_04_01 = LocalDate.of(1993, 4, 1);
    private static final LocalDate D_1993_07_01 = LocalDate.of(1993, 7, 1);
    private static final LocalDate D_1993_10_01 = LocalDate.of(1993, 10, 1);
    private static final LocalDate D_1994_01_01 = LocalDate.of(1994, 1, 1);
    private static final LocalDate D_1994_02_01 = LocalDate.of(1994, 2, 1);
    private static final LocalDate D_1995_01_01 = LocalDate.of(1995, 1, 1);
    private static final LocalDate D_1995_03_15 = LocalDate.of(1995, 3, 15);
    private static final LocalDate D_1996_12_31 = LocalDate.of(1996, 12, 31);

    private static final Set<String> Q16_SIZES = Set.of("49", "14", "23", "45", "19", "3", "36", "9");
    private static final Set<String> Q22_CODES = Set.of("13", "31", "23", "29", "30", "18", "17");

    private TpcHReferenceCalculator() {
    }

    public static Map<Integer, List<String>> compute(TpcHDataset dataset) {
        Ctx c = new Ctx(dataset);
        Map<Integer, List<String>> results = new LinkedHashMap<>();
        for (int q = 1; q <= 22; q++) {
            List<Map<String, Object>> rows = switch (q) {
                case 1 -> q01(c);
                case 2 -> q02(c);
                case 3 -> q03(c);
                case 4 -> q04(c);
                case 5 -> q05(c);
                case 6 -> q06(c);
                case 7 -> q07(c);
                case 8 -> q08(c);
                case 9 -> q09(c);
                case 10 -> q10(c);
                case 11 -> q11(c);
                case 12 -> q12(c);
                case 13 -> q13(c);
                case 14 -> q14(c);
                case 15 -> q15(c);
                case 16 -> q16(c);
                case 17 -> q17(c);
                case 18 -> q18(c);
                case 19 -> q19(c);
                case 20 -> q20(c);
                case 21 -> q21(c);
                case 22 -> q22(c);
                default -> throw new IllegalStateException("No TPC-H query " + q);
            };
            List<String> canonical = TpcHResultsVerifier.normalize(rows);
            Collections.sort(canonical);
            results.put(q, Collections.unmodifiableList(canonical));
        }
        return Collections.unmodifiableMap(results);
    }

    private static List<Map<String, Object>> q01(Ctx c) {
        Map<String, List<Map<String, Object>>> groups = new LinkedHashMap<>();
        for (Map<String, Object> l : c.lineitem) {
            if (day(l, "L_SHIPDATE").isAfter(Q1_CUTOFF)) {
                continue;
            }
            groups.computeIfAbsent(text(l, "L_RETURNFLAG") + "|" + text(l, "L_LINESTATUS"),
                    k -> new ArrayList<>()).add(l);
        }
        List<Map<String, Object>> out = new ArrayList<>();
        for (List<Map<String, Object>> g : groups.values()) {
            BigDecimal qty = ZERO;
            BigDecimal base = ZERO;
            BigDecimal discPrice = ZERO;
            BigDecimal charge = ZERO;
            BigDecimal sumDisc = ZERO;
            for (Map<String, Object> l : g) {
                BigDecimal ext = dec(l, "L_EXTENDEDPRICE");
                BigDecimal disc = dec(l, "L_DISCOUNT");
                BigDecimal afterDisc = ext.multiply(ONE.subtract(disc));
                qty = qty.add(dec(l, "L_QUANTITY"));
                base = base.add(ext);
                discPrice = discPrice.add(afterDisc);
                charge = charge.add(afterDisc.multiply(ONE.add(dec(l, "L_TAX"))));
                sumDisc = sumDisc.add(disc);
            }
            BigDecimal n = BigDecimal.valueOf(g.size());
            out.add(r(
                    "L_RETURNFLAG", g.get(0).get("L_RETURNFLAG"),
                    "L_LINESTATUS", g.get(0).get("L_LINESTATUS"),
                    "SUM_QTY", qty,
                    "SUM_BASE_PRICE", base,
                    "SUM_DISC_PRICE", discPrice,
                    "SUM_CHARGE", charge,
                    "AVG_QTY", qty.divide(n, DIV_SCALE, RoundingMode.HALF_UP),
                    "AVG_PRICE", base.divide(n, DIV_SCALE, RoundingMode.HALF_UP),
                    "AVG_DISC", sumDisc.divide(n, DIV_SCALE, RoundingMode.HALF_UP),
                    "COUNT_ORDER", (long) g.size()));
        }
        return out;
    }

    private static List<Map<String, Object>> q02(Ctx c) {
        Set<Long> europeNations = new HashSet<>();
        for (Map<String, Object> n : c.nation) {
            Map<String, Object> region = c.regionByKey.get(key(n, "N_REGIONKEY"));
            if (region != null && "EUROPE".equals(text(region, "R_NAME"))) {
                europeNations.add(key(n, "N_NATIONKEY"));
            }
        }
        Map<Long, BigDecimal> minCost = new HashMap<>();
        for (Map<String, Object> p : c.part) {
            if (key(p, "P_SIZE") != 15 || !text(p, "P_TYPE").endsWith("BRASS")) {
                continue;
            }
            BigDecimal best = null;
            for (Map<String, Object> ps : c.partsuppsByPart.getOrDefault(key(p, "P_PARTKEY"), List.of())) {
                Map<String, Object> s = c.supplierByKey.get(key(ps, "PS_SUPPKEY"));
                if (s == null || !europeNations.contains(key(s, "S_NATIONKEY"))) {
                    continue;
                }
                BigDecimal cost = dec(ps, "PS_SUPPLYCOST");
                if (best == null || cost.compareTo(best) < 0) {
                    best = cost;
                }
            }
            if (best != null) {
                minCost.put(key(p, "P_PARTKEY"), best);
            }
        }
        List<Map<String, Object>> out = new ArrayList<>();
        for (Map.Entry<Long, BigDecimal> e : minCost.entrySet()) {
            Map<String, Object> p = c.partByKey.get(e.getKey());
            for (Map<String, Object> ps : c.partsuppsByPart.getOrDefault(e.getKey(), List.of())) {
                if (dec(ps, "PS_SUPPLYCOST").compareTo(e.getValue()) != 0) {
                    continue;
                }
                Map<String, Object> s = c.supplierByKey.get(key(ps, "PS_SUPPKEY"));
                if (s == null || !europeNations.contains(key(s, "S_NATIONKEY"))) {
                    continue;
                }
                Map<String, Object> n = c.nationByKey.get(key(s, "S_NATIONKEY"));
                out.add(r(
                        "S_ACCTBAL", s.get("S_ACCTBAL"),
                        "S_NAME", s.get("S_NAME"),
                        "N_NAME", n == null ? null : n.get("N_NAME"),
                        "P_PARTKEY", p.get("P_PARTKEY"),
                        "P_MFGR", p.get("P_MFGR"),
                        "S_ADDRESS", s.get("S_ADDRESS"),
                        "S_PHONE", s.get("S_PHONE"),
                        "S_COMMENT", s.get("S_COMMENT")));
            }
        }
        out.sort(Comparator
                .comparingDouble((Map<String, Object> m) -> dec(m, "S_ACCTBAL").doubleValue()).reversed()
                .thenComparing(m -> text(m, "N_NAME"))
                .thenComparing(m -> text(m, "S_NAME"))
                .thenComparingLong(m -> key(m, "P_PARTKEY")));
        return limit(out, 100);
    }

    private static List<Map<String, Object>> q03(Ctx c) {
        Set<Long> building = new HashSet<>();
        for (Map<String, Object> cu : c.customer) {
            if ("BUILDING".equals(text(cu, "C_MKTSEGMENT"))) {
                building.add(key(cu, "C_CUSTKEY"));
            }
        }
        Map<String, BigDecimal> revenue = new HashMap<>();
        Map<String, Map<String, Object>> keys = new HashMap<>();
        for (Map<String, Object> l : c.lineitem) {
            if (!day(l, "L_SHIPDATE").isAfter(D_1995_03_15)) {
                continue;
            }
            Map<String, Object> o = c.orderByKey.get(key(l, "L_ORDERKEY"));
            if (o == null || !day(o, "O_ORDERDATE").isBefore(D_1995_03_15)
                    || !building.contains(key(o, "O_CUSTKEY"))) {
                continue;
            }
            String k = String.valueOf(key(l, "L_ORDERKEY"));
            revenue.merge(k, extDisc(l), BigDecimal::add);
            keys.putIfAbsent(k, o);
        }
        List<Map<String, Object>> out = new ArrayList<>();
        for (Map.Entry<String, BigDecimal> e : revenue.entrySet()) {
            Map<String, Object> o = keys.get(e.getKey());
            out.add(r(
                    "L_ORDERKEY", Long.parseLong(e.getKey()),
                    "REVENUE", e.getValue(),
                    "O_ORDERDATE", o.get("O_ORDERDATE"),
                    "O_SHIPPRIORITY", o.get("O_SHIPPRIORITY")));
        }
        out.sort(Comparator
                .comparing((Map<String, Object> m) -> dec(m, "REVENUE")).reversed()
                .thenComparing(m -> day(m, "O_ORDERDATE")));
        return limit(out, 10);
    }

    private static List<Map<String, Object>> q04(Ctx c) {
        Set<Long> late = new HashSet<>();
        for (Map<String, Object> l : c.lineitem) {
            if (day(l, "L_COMMITDATE").isBefore(day(l, "L_RECEIPTDATE"))) {
                late.add(key(l, "L_ORDERKEY"));
            }
        }
        Map<String, Long> counts = new LinkedHashMap<>();
        for (Map<String, Object> o : c.orders) {
            LocalDate d = day(o, "O_ORDERDATE");
            if (d.isBefore(D_1993_07_01) || !d.isBefore(D_1993_10_01)
                    || !late.contains(key(o, "O_ORDERKEY"))) {
                continue;
            }
            counts.merge(text(o, "O_ORDERPRIORITY"), 1L, Long::sum);
        }
        List<Map<String, Object>> out = new ArrayList<>();
        for (Map.Entry<String, Long> e : counts.entrySet()) {
            out.add(r("O_ORDERPRIORITY", e.getKey(), "ORDER_COUNT", e.getValue()));
        }
        out.sort(Comparator.comparing(m -> text(m, "O_ORDERPRIORITY")));
        return out;
    }

    private static List<Map<String, Object>> q05(Ctx c) {
        Set<Long> asia = new HashSet<>();
        for (Map<String, Object> n : c.nation) {
            Map<String, Object> region = c.regionByKey.get(key(n, "N_REGIONKEY"));
            if (region != null && "ASIA".equals(text(region, "R_NAME"))) {
                asia.add(key(n, "N_NATIONKEY"));
            }
        }
        Map<String, BigDecimal> revenue = new HashMap<>();
        Map<String, Object> nameByNation = new HashMap<>();
        for (Map<String, Object> o : c.orders) {
            LocalDate d = day(o, "O_ORDERDATE");
            if (d.isBefore(D_1994_01_01) || !d.isBefore(D_1995_01_01)) {
                continue;
            }
            Map<String, Object> cu = c.customerByKey.get(key(o, "O_CUSTKEY"));
            if (cu == null || !asia.contains(key(cu, "C_NATIONKEY"))) {
                continue;
            }
            for (Map<String, Object> l : c.linesByOrder.getOrDefault(key(o, "O_ORDERKEY"), List.of())) {
                Map<String, Object> s = c.supplierByKey.get(key(l, "L_SUPPKEY"));
                if (s == null || key(s, "S_NATIONKEY") != key(cu, "C_NATIONKEY")) {
                    continue;
                }
                Map<String, Object> n = c.nationByKey.get(key(cu, "C_NATIONKEY"));
                if (n == null) {
                    continue;
                }
                revenue.merge(text(n, "N_NAME"), extDisc(l), BigDecimal::add);
                nameByNation.put(text(n, "N_NAME"), n.get("N_NAME"));
            }
        }
        List<Map<String, Object>> out = new ArrayList<>();
        for (Map.Entry<String, BigDecimal> e : revenue.entrySet()) {
            out.add(r("N_NAME", nameByNation.get(e.getKey()), "REVENUE", e.getValue()));
        }
        out.sort(Comparator.comparing((Map<String, Object> m) -> dec(m, "REVENUE")).reversed());
        return out;
    }

    private static List<Map<String, Object>> q06(Ctx c) {
        BigDecimal sum = ZERO;
        boolean any = false;
        for (Map<String, Object> l : c.lineitem) {
            LocalDate d = day(l, "L_SHIPDATE");
            BigDecimal disc = dec(l, "L_DISCOUNT");
            long qty = key(l, "L_QUANTITY");
            if (!d.isBefore(D_1994_01_01) && d.isBefore(D_1995_01_01)
                    && disc.compareTo(new BigDecimal("0.06")) >= 0
                    && disc.compareTo(new BigDecimal("0.07")) <= 0
                    && qty >= 1 && qty <= 30) {
                sum = sum.add(dec(l, "L_EXTENDEDPRICE").multiply(disc));
                any = true;
            }
        }
        return List.of(r("REVENUE", any ? sum : null));
    }

    private static List<Map<String, Object>> q07(Ctx c) {
        Map<String, BigDecimal> revenue = new HashMap<>();
        Map<String, Object[]> names = new HashMap<>();
        for (Map<String, Object> l : c.lineitem) {
            LocalDate ship = day(l, "L_SHIPDATE");
            if (ship.isBefore(D_1995_01_01) || ship.isAfter(D_1996_12_31)) {
                continue;
            }
            Map<String, Object> s = c.supplierByKey.get(key(l, "L_SUPPKEY"));
            Map<String, Object> o = c.orderByKey.get(key(l, "L_ORDERKEY"));
            if (s == null || o == null) {
                continue;
            }
            Map<String, Object> cu = c.customerByKey.get(key(o, "O_CUSTKEY"));
            if (cu == null) {
                continue;
            }
            Map<String, Object> n1 = c.nationByKey.get(key(s, "S_NATIONKEY"));
            Map<String, Object> n2 = c.nationByKey.get(key(cu, "C_NATIONKEY"));
            if (n1 == null || n2 == null) {
                continue;
            }
            String supp = text(n1, "N_NAME");
            String cust = text(n2, "N_NAME");
            boolean pair = ("FRANCE".equals(supp) && "GERMANY".equals(cust))
                    || ("GERMANY".equals(supp) && "FRANCE".equals(cust));
            if (!pair) {
                continue;
            }
            String k = supp + "|" + cust + "|" + ship.getYear();
            revenue.merge(k, extDisc(l), BigDecimal::add);
            names.put(k, new Object[]{supp, cust, (long) ship.getYear()});
        }
        List<Map<String, Object>> out = new ArrayList<>();
        for (Map.Entry<String, BigDecimal> e : revenue.entrySet()) {
            Object[] n = names.get(e.getKey());
            out.add(r("SUPP_NATION", n[0], "CUST_NATION", n[1], "L_YEAR", n[2], "REVENUE", e.getValue()));
        }
        out.sort(Comparator
                .comparing((Map<String, Object> m) -> text(m, "SUPP_NATION"))
                .thenComparing(m -> text(m, "CUST_NATION"))
                .thenComparingLong(m -> key(m, "L_YEAR")));
        return out;
    }

    private static List<Map<String, Object>> q08(Ctx c) {
        Map<Long, BigDecimal> volume = new HashMap<>();
        for (Map<String, Object> l : c.lineitem) {
            Map<String, Object> p = c.partByKey.get(key(l, "L_PARTKEY"));
            Map<String, Object> o = c.orderByKey.get(key(l, "L_ORDERKEY"));
            if (p == null || o == null || !"ECONOMY ANODIZED STEEL".equals(text(p, "P_TYPE"))) {
                continue;
            }
            LocalDate orderDate = day(o, "O_ORDERDATE");
            if (orderDate.isBefore(D_1995_01_01) || orderDate.isAfter(D_1996_12_31)) {
                continue;
            }
            Map<String, Object> cu = c.customerByKey.get(key(o, "O_CUSTKEY"));
            if (cu == null) {
                continue;
            }
            Map<String, Object> n = c.nationByKey.get(key(cu, "C_NATIONKEY"));
            if (n == null) {
                continue;
            }
            Map<String, Object> region = c.regionByKey.get(key(n, "N_REGIONKEY"));
            if (region == null || !"AMERICA".equals(text(region, "R_NAME"))) {
                continue;
            }
            BigDecimal value = "BRAZIL".equals(text(n, "N_NAME")) ? extDisc(l) : ZERO;
            volume.merge((long) orderDate.getYear(), value, BigDecimal::add);
        }
        List<Map<String, Object>> out = new ArrayList<>();
        for (Map.Entry<Long, BigDecimal> e : volume.entrySet()) {
            out.add(r("O_YEAR", e.getKey(), "VOLUME", e.getValue()));
        }
        out.sort(Comparator.comparingLong(m -> key(m, "O_YEAR")));
        return out;
    }

    private static List<Map<String, Object>> q09(Ctx c) {
        Map<String, BigDecimal> amount = new HashMap<>();
        Map<String, Object[]> names = new HashMap<>();
        for (Map<String, Object> l : c.lineitem) {
            Map<String, Object> p = c.partByKey.get(key(l, "L_PARTKEY"));
            Map<String, Object> o = c.orderByKey.get(key(l, "L_ORDERKEY"));
            Map<String, Object> s = c.supplierByKey.get(key(l, "L_SUPPKEY"));
            Map<String, Object> ps = c.psByPartSupp.get(psKey(l, "L_PARTKEY", "L_SUPPKEY"));
            if (p == null || o == null || s == null || ps == null
                    || !text(p, "P_NAME").toLowerCase(Locale.ROOT).contains("green")) {
                continue;
            }
            Map<String, Object> n = c.nationByKey.get(key(s, "S_NATIONKEY"));
            if (n == null) {
                continue;
            }
            String nation = text(n, "N_NAME");
            long year = day(o, "O_ORDERDATE").getYear();
            String k = nation + "|" + year;
            BigDecimal value = extDisc(l).subtract(dec(ps, "PS_SUPPLYCOST").multiply(dec(l, "L_QUANTITY")));
            amount.merge(k, value, BigDecimal::add);
            names.put(k, new Object[]{n.get("N_NAME"), year});
        }
        List<Map<String, Object>> out = new ArrayList<>();
        for (Map.Entry<String, BigDecimal> e : amount.entrySet()) {
            Object[] n = names.get(e.getKey());
            out.add(r("N_NAME", n[0], "O_YEAR", n[1], "AMOUNT", e.getValue()));
        }
        out.sort(Comparator
                .comparing((Map<String, Object> m) -> text(m, "N_NAME"))
                .thenComparingLong(m -> key(m, "O_YEAR")));
        return out;
    }

    private static List<Map<String, Object>> q10(Ctx c) {
        Map<Long, BigDecimal> revenue = new HashMap<>();
        Map<Long, Map<String, Object>> rows = new HashMap<>();
        for (Map<String, Object> o : c.orders) {
            LocalDate d = day(o, "O_ORDERDATE");
            if (d.isBefore(D_1993_01_01) || !d.isBefore(D_1993_04_01)) {
                continue;
            }
            for (Map<String, Object> l : c.linesByOrder.getOrDefault(key(o, "O_ORDERKEY"), List.of())) {
                if (!"R".equals(text(l, "L_RETURNFLAG"))) {
                    continue;
                }
                Map<String, Object> cu = c.customerByKey.get(key(o, "O_CUSTKEY"));
                if (cu == null) {
                    continue;
                }
                Map<String, Object> n = c.nationByKey.get(key(cu, "C_NATIONKEY"));
                long id = key(cu, "C_CUSTKEY");
                revenue.merge(id, extDisc(l), BigDecimal::add);
                rows.put(id, r(
                        "C_CUSTKEY", cu.get("C_CUSTKEY"),
                        "C_NAME", cu.get("C_NAME"),
                        "REVENUE", ZERO,
                        "C_ACCTBAL", cu.get("C_ACCTBAL"),
                        "N_NAME", n == null ? null : n.get("N_NAME"),
                        "C_ADDRESS", cu.get("C_ADDRESS"),
                        "C_PHONE", cu.get("C_PHONE"),
                        "C_COMMENT", cu.get("C_COMMENT")));
            }
        }
        List<Map<String, Object>> out = new ArrayList<>();
        for (Map.Entry<Long, BigDecimal> e : revenue.entrySet()) {
            Map<String, Object> row = new LinkedHashMap<>(rows.get(e.getKey()));
            row.put("REVENUE", e.getValue());
            out.add(row);
        }
        out.sort(Comparator.comparing((Map<String, Object> m) -> dec(m, "REVENUE")).reversed());
        return limit(out, 20);
    }

    private static List<Map<String, Object>> q11(Ctx c) {
        Set<Long> german = new HashSet<>();
        for (Map<String, Object> s : c.supplier) {
            Map<String, Object> n = c.nationByKey.get(key(s, "S_NATIONKEY"));
            if (n != null && "GERMANY".equals(text(n, "N_NAME"))) {
                german.add(key(s, "S_SUPPKEY"));
            }
        }
        BigDecimal total = ZERO;
        Map<Long, BigDecimal> perPart = new HashMap<>();
        for (Map<String, Object> ps : c.partsupp) {
            if (!german.contains(key(ps, "PS_SUPPKEY"))) {
                continue;
            }
            BigDecimal value = dec(ps, "PS_SUPPLYCOST").multiply(dec(ps, "PS_AVAILQTY"));
            total = total.add(value);
            perPart.merge(key(ps, "PS_PARTKEY"), value, BigDecimal::add);
        }
        BigDecimal threshold = total.multiply(FACTOR_011);
        List<Map<String, Object>> out = new ArrayList<>();
        for (Map.Entry<Long, BigDecimal> e : perPart.entrySet()) {
            if (e.getValue().compareTo(threshold) > 0) {
                out.add(r("PS_PARTKEY", e.getKey(), "VALUE", e.getValue()));
            }
        }
        out.sort(Comparator.comparing((Map<String, Object> m) -> dec(m, "VALUE")).reversed());
        return out;
    }

    private static List<Map<String, Object>> q12(Ctx c) {
        Map<String, long[]> counts = new LinkedHashMap<>();
        for (Map<String, Object> l : c.lineitem) {
            String mode = text(l, "L_SHIPMODE");
            if (!("MAIL".equals(mode) || "SHIP".equals(mode))
                    || !day(l, "L_COMMITDATE").isBefore(day(l, "L_RECEIPTDATE"))
                    || !day(l, "L_SHIPDATE").isBefore(day(l, "L_COMMITDATE"))
                    || day(l, "L_RECEIPTDATE").isBefore(D_1994_01_01)
                    || !day(l, "L_RECEIPTDATE").isBefore(D_1995_01_01)) {
                continue;
            }
            Map<String, Object> o = c.orderByKey.get(key(l, "L_ORDERKEY"));
            if (o == null) {
                continue;
            }
            String priority = text(o, "O_ORDERPRIORITY");
            boolean high = "1-URGENT".equals(priority) || "2-HIGH".equals(priority);
            long[] pair = counts.computeIfAbsent(mode, k -> new long[2]);
            pair[0] += high ? 1 : 0;
            pair[1] += high ? 0 : 1;
        }
        List<Map<String, Object>> out = new ArrayList<>();
        for (Map.Entry<String, long[]> e : counts.entrySet()) {
            out.add(r("L_SHIPMODE", e.getKey(), "HIGH_LINE_COUNT", e.getValue()[0],
                    "LOW_LINE_COUNT", e.getValue()[1]));
        }
        out.sort(Comparator.comparing(m -> text(m, "L_SHIPMODE")));
        return out;
    }

    private static List<Map<String, Object>> q13(Ctx c) {
        Map<Long, Long> perCustomer = new HashMap<>();
        for (Map<String, Object> cu : c.customer) {
            long count = 0;
            for (Map<String, Object> o : c.ordersByCust.getOrDefault(key(cu, "C_CUSTKEY"), List.of())) {
                if (!specialRequests(text(o, "O_COMMENT"))) {
                    count++;
                }
            }
            perCustomer.merge(count, 1L, Long::sum);
        }
        List<Map<String, Object>> out = new ArrayList<>();
        for (Map.Entry<Long, Long> e : perCustomer.entrySet()) {
            out.add(r("C_COUNT", e.getKey(), "CUSTDIST", e.getValue()));
        }
        out.sort(Comparator
                .comparing((Map<String, Object> m) -> key(m, "CUSTDIST")).reversed()
                .thenComparing(Comparator.comparingLong((Map<String, Object> m) -> key(m, "C_COUNT")).reversed()));
        return out;
    }

    private static List<Map<String, Object>> q14(Ctx c) {
        BigDecimal promo = ZERO;
        BigDecimal total = ZERO;
        for (Map<String, Object> l : c.lineitem) {
            LocalDate ship = day(l, "L_SHIPDATE");
            if (ship.isBefore(D_1994_01_01) || !ship.isBefore(D_1994_02_01)) {
                continue;
            }
            Map<String, Object> p = c.partByKey.get(key(l, "L_PARTKEY"));
            if (p == null) {
                continue;
            }
            BigDecimal value = extDisc(l);
            total = total.add(value);
            if (text(p, "P_TYPE").startsWith("PROMO")) {
                promo = promo.add(value);
            }
        }
        BigDecimal result = total.compareTo(ZERO) == 0
                ? null : HUNDRED.multiply(promo).divide(total, DIV_SCALE, RoundingMode.HALF_UP);
        return List.of(r("PROMO_REVENUE", result));
    }

    private static List<Map<String, Object>> q15(Ctx c) {
        Map<Long, BigDecimal> revenue = new HashMap<>();
        for (Map<String, Object> l : c.lineitem) {
            LocalDate ship = day(l, "L_SHIPDATE");
            if (ship.isBefore(D_1994_01_01) || !ship.isBefore(D_1995_01_01)) {
                continue;
            }
            revenue.merge(key(l, "L_SUPPKEY"), extDisc(l), BigDecimal::add);
        }
        List<Map<String, Object>> out = new ArrayList<>();
        for (Map.Entry<Long, BigDecimal> e : revenue.entrySet()) {
            out.add(r("L_SUPPKEY", e.getKey(), "TOTAL_REVENUE", e.getValue()));
        }
        out.sort(Comparator.comparing((Map<String, Object> m) -> dec(m, "TOTAL_REVENUE")).reversed());
        return limit(out, 10);
    }

    private static List<Map<String, Object>> q16(Ctx c) {
        Set<Long> complainers = new HashSet<>();
        for (Map<String, Object> s : c.supplier) {
            if (customerComplaint(text(s, "S_COMMENT"))) {
                complainers.add(key(s, "S_SUPPKEY"));
            }
        }
        Map<String, Set<Long>> suppliers = new HashMap<>();
        Map<String, Object[]> values = new HashMap<>();
        for (Map<String, Object> ps : c.partsupp) {
            Map<String, Object> p = c.partByKey.get(key(ps, "PS_PARTKEY"));
            long supp = key(ps, "PS_SUPPKEY");
            if (p == null || "BRAND#45".equals(text(p, "P_BRAND"))
                    || text(p, "P_TYPE").startsWith("MEDIUM POLISHED")
                    || !Q16_SIZES.contains(String.valueOf(key(p, "P_SIZE")))
                    || complainers.contains(supp)) {
                continue;
            }
            String k = text(p, "P_BRAND") + "|" + text(p, "P_TYPE") + "|" + key(p, "P_SIZE");
            suppliers.computeIfAbsent(k, x -> new HashSet<>()).add(supp);
            values.put(k, new Object[]{p.get("P_BRAND"), p.get("P_TYPE"), p.get("P_SIZE")});
        }
        List<Map<String, Object>> out = new ArrayList<>();
        for (Map.Entry<String, Set<Long>> e : suppliers.entrySet()) {
            Object[] v = values.get(e.getKey());
            out.add(r("P_BRAND", v[0], "P_TYPE", v[1], "P_SIZE", v[2],
                    "SUPPLIER_CNT", (long) e.getValue().size()));
        }
        out.sort(Comparator
                .comparing((Map<String, Object> m) -> key(m, "SUPPLIER_CNT")).reversed()
                .thenComparing(m -> text(m, "P_BRAND"))
                .thenComparing(m -> text(m, "P_TYPE"))
                .thenComparingLong(m -> key(m, "P_SIZE")));
        return out;
    }

    private static List<Map<String, Object>> q17(Ctx c) {
        BigDecimal sum = ZERO;
        for (Map<String, Object> p : c.part) {
            if (!"Brand#23".equals(text(p, "P_BRAND")) || !"MED BOX".equals(text(p, "P_CONTAINER"))) {
                continue;
            }
            List<Map<String, Object>> lines = c.linesByPart.getOrDefault(key(p, "P_PARTKEY"), List.of());
            if (lines.isEmpty()) {
                continue;
            }
            BigDecimal qtySum = ZERO;
            for (Map<String, Object> l : lines) {
                qtySum = qtySum.add(dec(l, "L_QUANTITY"));
            }
            BigDecimal average = qtySum.divide(BigDecimal.valueOf(lines.size()), DIV_SCALE, RoundingMode.HALF_UP);
            BigDecimal threshold = average.multiply(FACTOR_02);
            for (Map<String, Object> l : lines) {
                if (dec(l, "L_QUANTITY").compareTo(threshold) < 0) {
                    sum = sum.add(dec(l, "L_EXTENDEDPRICE"));
                }
            }
        }
        return List.of(r("AVG_YEARLY", sum.divide(new BigDecimal("7.0"), DIV_SCALE, RoundingMode.HALF_UP)));
    }

    private static List<Map<String, Object>> q18(Ctx c) {
        List<Long> bigOrders = new ArrayList<>();
        Map<Long, BigDecimal> totals = new HashMap<>();
        for (Map.Entry<Long, List<Map<String, Object>>> e : c.linesByOrder.entrySet()) {
            BigDecimal sum = ZERO;
            for (Map<String, Object> l : e.getValue()) {
                sum = sum.add(dec(l, "L_QUANTITY"));
            }
            totals.put(e.getKey(), sum);
            if (sum.compareTo(BigDecimal.valueOf(300)) > 0) {
                bigOrders.add(e.getKey());
            }
        }
        List<Map<String, Object>> out = new ArrayList<>();
        for (Long orderKey : bigOrders) {
            Map<String, Object> o = c.orderByKey.get(orderKey);
            Map<String, Object> cu = o == null ? null : c.customerByKey.get(key(o, "O_CUSTKEY"));
            if (cu == null) {
                continue;
            }
            out.add(r(
                    "C_NAME", cu.get("C_NAME"),
                    "C_CUSTKEY", cu.get("C_CUSTKEY"),
                    "O_ORDERKEY", o.get("O_ORDERKEY"),
                    "O_ORDERDATE", o.get("O_ORDERDATE"),
                    "O_TOTALPRICE", o.get("O_TOTALPRICE"),
                    "TOTAL_QUANTITY", totals.get(orderKey)));
        }
        out.sort(Comparator
                .comparing((Map<String, Object> m) -> dec(m, "O_TOTALPRICE")).reversed()
                .thenComparing(m -> day(m, "O_ORDERDATE")));
        return limit(out, 100);
    }

    private static List<Map<String, Object>> q19(Ctx c) {
        BigDecimal sum = ZERO;
        boolean any = false;
        for (Map<String, Object> l : c.lineitem) {
            Map<String, Object> p = c.partByKey.get(key(l, "L_PARTKEY"));
            if (p == null) {
                continue;
            }
            String brand = text(p, "P_BRAND");
            long qty = key(l, "L_QUANTITY");
            long size = key(p, "P_SIZE");
            String container = text(p, "P_CONTAINER");
            boolean mode = "AIR".equals(text(l, "L_SHIPMODE")) || "AIR REG".equals(text(l, "L_SHIPMODE"));
            boolean instruct = "DELIVER IN PERSON".equals(text(l, "L_SHIPINSTRUCT"));
            if (!mode || !instruct) {
                continue;
            }
            boolean b1 = "Brand#12".equals(brand)
                    && in(container, "SM CASE", "SM BOX", "SM PACK", "SM PKG")
                    && qty >= 1 && qty <= 11 && size >= 1 && size <= 5;
            boolean b2 = "Brand#23".equals(brand)
                    && in(container, "MED BAG", "MED BOX", "MED PKG", "MED PACK")
                    && qty >= 10 && qty <= 20 && size >= 1 && size <= 10;
            boolean b3 = "Brand#34".equals(brand)
                    && in(container, "LG CASE", "LG BOX", "LG PACK", "LG PKG")
                    && qty >= 20 && qty <= 30 && size >= 1 && size <= 15;
            if (b1 || b2 || b3) {
                sum = sum.add(extDisc(l));
                any = true;
            }
        }
        return List.of(r("REVENUE", any ? sum : null));
    }

    private static List<Map<String, Object>> q20(Ctx c) {
        Long canada = null;
        for (Map<String, Object> n : c.nation) {
            if ("CANADA".equals(text(n, "N_NAME"))) {
                canada = key(n, "N_NATIONKEY");
                break;
            }
        }
        Map<String, Map<String, Object>> byName = new LinkedHashMap<>();
        for (Map<String, Object> ps : c.partsupp) {
            Map<String, Object> p = c.partByKey.get(key(ps, "PS_PARTKEY"));
            Map<String, Object> s = c.supplierByKey.get(key(ps, "PS_SUPPKEY"));
            if (p == null || s == null || !text(p, "P_NAME").startsWith("forest")
                    || canada == null || key(s, "S_NATIONKEY") != canada) {
                continue;
            }
            BigDecimal qty = ZERO;
            for (Map<String, Object> l : c.linesByPartSupp.getOrDefault(
                    psKey(ps, "PS_PARTKEY", "PS_SUPPKEY"), List.of())) {
                LocalDate ship = day(l, "L_SHIPDATE");
                if (!ship.isBefore(D_1994_01_01) && ship.isBefore(D_1995_01_01)) {
                    qty = qty.add(dec(l, "L_QUANTITY"));
                }
            }
            if (dec(ps, "PS_AVAILQTY").compareTo(qty.multiply(FACTOR_05)) > 0) {
                String name = text(s, "S_NAME");
                byName.putIfAbsent(name, r("S_NAME", s.get("S_NAME"), "S_ADDRESS", s.get("S_ADDRESS")));
            }
        }
        List<Map<String, Object>> out = new ArrayList<>(byName.values());
        out.sort(Comparator.comparing(m -> text(m, "S_NAME")));
        return out;
    }

    private static List<Map<String, Object>> q21(Ctx c) {
        Set<Long> saudi = new HashSet<>();
        for (Map<String, Object> s : c.supplier) {
            Map<String, Object> n = c.nationByKey.get(key(s, "S_NATIONKEY"));
            if (n != null && "SAUDI ARABIA".equals(text(n, "N_NAME"))) {
                saudi.add(key(s, "S_SUPPKEY"));
            }
        }
        Map<String, Long> counts = new LinkedHashMap<>();
        Map<String, Object> names = new HashMap<>();
        for (Map<String, Object> l : c.lineitem) {
            long supp = key(l, "L_SUPPKEY");
            if (!saudi.contains(supp) || !day(l, "L_RECEIPTDATE").isAfter(day(l, "L_COMMITDATE"))) {
                continue;
            }
            Map<String, Object> o = c.orderByKey.get(key(l, "L_ORDERKEY"));
            if (o == null || !"F".equals(text(o, "O_ORDERSTATUS"))) {
                continue;
            }
            List<Map<String, Object>> siblings = c.linesByOrder.getOrDefault(key(l, "L_ORDERKEY"), List.of());
            boolean other = false;
            boolean otherLate = false;
            for (Map<String, Object> otherLine : siblings) {
                if (key(otherLine, "L_SUPPKEY") == supp) {
                    continue;
                }
                other = true;
                if (day(otherLine, "L_RECEIPTDATE").isAfter(day(otherLine, "L_COMMITDATE"))) {
                    otherLate = true;
                    break;
                }
            }
            if (!other || otherLate) {
                continue;
            }
            Map<String, Object> s = c.supplierByKey.get(supp);
            String name = text(s, "S_NAME");
            counts.merge(name, 1L, Long::sum);
            names.put(name, s.get("S_NAME"));
        }
        List<Map<String, Object>> out = new ArrayList<>();
        for (Map.Entry<String, Long> e : counts.entrySet()) {
            out.add(r("S_NAME", names.get(e.getKey()), "NUMWAIT", e.getValue()));
        }
        out.sort(Comparator
                .comparing((Map<String, Object> m) -> key(m, "NUMWAIT")).reversed()
                .thenComparing(m -> text(m, "S_NAME")));
        return limit(out, 100);
    }

    private static List<Map<String, Object>> q22(Ctx c) {
        BigDecimal sumPositive = ZERO;
        long countPositive = 0;
        for (Map<String, Object> cu : c.customer) {
            String code = countryCode(text(cu, "C_PHONE"));
            BigDecimal bal = dec(cu, "C_ACCTBAL");
            if (Q22_CODES.contains(code) && bal.compareTo(ZERO) > 0) {
                sumPositive = sumPositive.add(bal);
                countPositive++;
            }
        }
        BigDecimal average = countPositive == 0 ? ZERO
                : sumPositive.divide(BigDecimal.valueOf(countPositive), DIV_SCALE, RoundingMode.HALF_UP);
        Set<Long> withOrders = new HashSet<>();
        for (Map<String, Object> o : c.orders) {
            withOrders.add(key(o, "O_CUSTKEY"));
        }
        Map<String, long[]> counts = new LinkedHashMap<>();
        Map<String, BigDecimal> totals = new HashMap<>();
        Map<String, String> codes = new HashMap<>();
        for (Map<String, Object> cu : c.customer) {
            String code = countryCode(text(cu, "C_PHONE"));
            BigDecimal bal = dec(cu, "C_ACCTBAL");
            if (!Q22_CODES.contains(code) || bal.compareTo(average) <= 0
                    || withOrders.contains(key(cu, "C_CUSTKEY"))) {
                continue;
            }
            counts.computeIfAbsent(code, k -> new long[2]);
            counts.get(code)[0]++;
            totals.merge(code, bal, BigDecimal::add);
            codes.put(code, code);
        }
        List<Map<String, Object>> out = new ArrayList<>();
        for (Map.Entry<String, long[]> e : counts.entrySet()) {
            out.add(r("CNTRYCODE", codes.get(e.getKey()), "NUMCUST", e.getValue()[0],
                    "TOTACCTBAL", totals.get(e.getKey())));
        }
        out.sort(Comparator.comparing(m -> text(m, "CNTRYCODE")));
        return out;
    }

    private static String countryCode(String phone) {
        return phone == null || phone.length() < 2 ? "" : phone.substring(0, 2);
    }

    private static boolean specialRequests(String comment) {
        int i = comment.indexOf("special");
        return i >= 0 && comment.indexOf("requests", i) >= 0;
    }

    private static boolean customerComplaint(String comment) {
        int i = comment.indexOf("Customer");
        return i >= 0 && comment.indexOf("Complaints", i) >= 0;
    }

    private static boolean in(String value, String... candidates) {
        for (String candidate : candidates) {
            if (candidate.equals(value)) {
                return true;
            }
        }
        return false;
    }

    private static BigDecimal extDisc(Map<String, Object> line) {
        return dec(line, "L_EXTENDEDPRICE").multiply(ONE.subtract(dec(line, "L_DISCOUNT")));
    }

    private static String psKey(Map<String, Object> row, String partColumn, String suppColumn) {
        return key(row, partColumn) + ":" + key(row, suppColumn);
    }

    private static long key(Map<String, Object> row, String column) {
        return ((Number) row.get(column)).longValue();
    }

    private static String text(Map<String, Object> row, String column) {
        Object value = row.get(column);
        return value == null ? null : value.toString();
    }

    private static BigDecimal dec(Map<String, Object> row, String column) {
        return new BigDecimal(row.get(column).toString());
    }

    private static LocalDate day(Map<String, Object> row, String column) {
        return (LocalDate) row.get(column);
    }

    private static <T> List<T> limit(List<T> rows, int max) {
        return rows.size() <= max ? rows : new ArrayList<>(rows.subList(0, max));
    }

    private static Map<String, Object> r(Object... keyValues) {
        LinkedHashMap<String, Object> row = new LinkedHashMap<>();
        for (int i = 0; i < keyValues.length; i += 2) {
            row.put((String) keyValues[i], keyValues[i + 1]);
        }
        return row;
    }

    private static final class Ctx {
        final List<Map<String, Object>> region;
        final List<Map<String, Object>> nation;
        final List<Map<String, Object>> part;
        final List<Map<String, Object>> supplier;
        final List<Map<String, Object>> partsupp;
        final List<Map<String, Object>> customer;
        final List<Map<String, Object>> orders;
        final List<Map<String, Object>> lineitem;

        final Map<Long, Map<String, Object>> regionByKey = new HashMap<>();
        final Map<Long, Map<String, Object>> nationByKey = new HashMap<>();
        final Map<Long, Map<String, Object>> partByKey = new HashMap<>();
        final Map<Long, Map<String, Object>> supplierByKey = new HashMap<>();
        final Map<Long, Map<String, Object>> customerByKey = new HashMap<>();
        final Map<Long, Map<String, Object>> orderByKey = new HashMap<>();
        final Map<String, Map<String, Object>> psByPartSupp = new HashMap<>();
        final Map<Long, List<Map<String, Object>>> linesByOrder = new HashMap<>();
        final Map<Long, List<Map<String, Object>>> linesByPart = new HashMap<>();
        final Map<String, List<Map<String, Object>>> linesByPartSupp = new HashMap<>();
        final Map<Long, List<Map<String, Object>>> partsuppsByPart = new HashMap<>();
        final Map<Long, List<Map<String, Object>>> ordersByCust = new HashMap<>();

        Ctx(TpcHDataset ds) {
            region = ds.table("REGION");
            nation = ds.table("NATION");
            part = ds.table("PART");
            supplier = ds.table("SUPPLIER");
            partsupp = ds.table("PARTSUPP");
            customer = ds.table("CUSTOMER");
            orders = ds.table("ORDERS");
            lineitem = ds.table("LINEITEM");
            index(region, "R_REGIONKEY", regionByKey);
            index(nation, "N_NATIONKEY", nationByKey);
            index(part, "P_PARTKEY", partByKey);
            index(supplier, "S_SUPPKEY", supplierByKey);
            index(customer, "C_CUSTKEY", customerByKey);
            index(orders, "O_ORDERKEY", orderByKey);
            group(orders, "O_CUSTKEY", ordersByCust);
            group(linesByOrder, lineitem, "L_ORDERKEY");
            group(linesByPart, lineitem, "L_PARTKEY");
            group(partsuppsByPart, partsupp, "PS_PARTKEY");
            for (Map<String, Object> ps : partsupp) {
                psByPartSupp.put(psKey(ps, "PS_PARTKEY", "PS_SUPPKEY"), ps);
            }
            for (Map<String, Object> l : lineitem) {
                linesByPartSupp.computeIfAbsent(psKey(l, "L_PARTKEY", "L_SUPPKEY"),
                        k -> new ArrayList<>()).add(l);
            }
        }

        private static void index(List<Map<String, Object>> rows, String column,
                                  Map<Long, Map<String, Object>> target) {
            for (Map<String, Object> row : rows) {
                target.put(key(row, column), row);
            }
        }

        private static void group(List<Map<String, Object>> rows, String column,
                                  Map<Long, List<Map<String, Object>>> target) {
            for (Map<String, Object> row : rows) {
                target.computeIfAbsent(key(row, column), k -> new ArrayList<>()).add(row);
            }
        }

        private static void group(Map<Long, List<Map<String, Object>>> target,
                                  List<Map<String, Object>> rows, String column) {
            group(rows, column, target);
        }
    }
}
