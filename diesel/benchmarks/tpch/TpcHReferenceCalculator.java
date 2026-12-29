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

    private static final String COL_N_NAME = "N_NAME";
    private static final String COL_O_ORDERDATE = "O_ORDERDATE";
    private static final String COL_S_NAME = "S_NAME";
    private static final String COL_L_ORDERKEY = "L_ORDERKEY";
    private static final String COL_REVENUE = "REVENUE";
    private static final String COL_S_NATIONKEY = "S_NATIONKEY";
    private static final String COL_C_CUSTKEY = "C_CUSTKEY";
    private static final String COL_L_SUPPKEY = "L_SUPPKEY";
    private static final String COL_L_SHIPDATE = "L_SHIPDATE";
    private static final String COL_L_QUANTITY = "L_QUANTITY";
    private static final String COL_P_TYPE = "P_TYPE";
    private static final String COL_O_CUSTKEY = "O_CUSTKEY";
    private static final String COL_P_PARTKEY = "P_PARTKEY";
    private static final String COL_P_SIZE = "P_SIZE";
    private static final String COL_PS_SUPPKEY = "PS_SUPPKEY";
    private static final String COL_L_PARTKEY = "L_PARTKEY";
    private static final String COL_PS_PARTKEY = "PS_PARTKEY";
    private static final String COL_P_BRAND = "P_BRAND";
    private static final String SEP_PIPE = "|";
    private static final String COL_L_RECEIPTDATE = "L_RECEIPTDATE";
    private static final String COL_O_ORDERKEY = "O_ORDERKEY";
    private static final String COL_C_NATIONKEY = "C_NATIONKEY";
    private static final String COL_L_SHIPMODE = "L_SHIPMODE";
    private static final String NO_TPCH_QUERY_MSG = "No TPC-H query ";
    private static final String COL_L_COMMITDATE = "L_COMMITDATE";
    private static final String COL_L_RETURNFLAG = "L_RETURNFLAG";
    private static final String COL_L_EXTENDEDPRICE = "L_EXTENDEDPRICE";
    private static final String COL_PS_SUPPLYCOST = "PS_SUPPLYCOST";
    private static final String COL_S_ADDRESS = "S_ADDRESS";
    private static final String COL_O_ORDERPRIORITY = "O_ORDERPRIORITY";
    private static final String COL_O_YEAR = "O_YEAR";
    private static final String COL_C_NAME = "C_NAME";
    private static final String COL_C_ACCTBAL = "C_ACCTBAL";
    private static final String COL_C_PHONE = "C_PHONE";
    private static final String COL_S_SUPPKEY = "S_SUPPKEY";
    private static final String COL_L_LINESTATUS = "L_LINESTATUS";
    private static final String COL_L_DISCOUNT = "L_DISCOUNT";
    private static final String COL_S_ACCTBAL = "S_ACCTBAL";
    private static final String COL_N_NATIONKEY = "N_NATIONKEY";
    private static final String COL_S_COMMENT = "S_COMMENT";
    private static final String NATION_GERMANY = "GERMANY";
    private static final String COL_O_TOTALPRICE = "O_TOTALPRICE";

    private TpcHReferenceCalculator() {
    }

    public static Map<Integer, List<String>> compute(TpcHDataset dataset) {
        Ctx c = new Ctx(dataset);
        Map<Integer, List<String>> results = new LinkedHashMap<>();
        for (int q = 1; q <= 22; q++) {
            List<Map<String, Object>> rows = executeQuery(c, q);
            List<String> canonical = TpcHResultsVerifier.normalize(rows);
            Collections.sort(canonical);
            results.put(q, Collections.unmodifiableList(canonical));
        }
        return Collections.unmodifiableMap(results);
    }

    private static List<Map<String, Object>> executeQuery(Ctx c, int q) {
        if (q <= 5) {
            return query01To05(c, q);
        }
        if (q <= 10) {
            return query06To10(c, q);
        }
        if (q <= 15) {
            return query11To15(c, q);
        }
        if (q <= 20) {
            return query16To20(c, q);
        }
        return query21To22(c, q);
    }

    private static List<Map<String, Object>> query01To05(Ctx c, int q) {
        if (q == 1) {
            return q01(c);
        }
        if (q == 2) {
            return q02(c);
        }
        if (q == 3) {
            return q03(c);
        }
        if (q == 4) {
            return q04(c);
        }
        if (q == 5) {
            return q05(c);
        }
        throw new IllegalStateException(NO_TPCH_QUERY_MSG + q);
    }

    private static List<Map<String, Object>> query06To10(Ctx c, int q) {
        if (q == 6) {
            return q06(c);
        }
        if (q == 7) {
            return q07(c);
        }
        if (q == 8) {
            return q08(c);
        }
        if (q == 9) {
            return q09(c);
        }
        if (q == 10) {
            return q10(c);
        }
        throw new IllegalStateException(NO_TPCH_QUERY_MSG + q);
    }

    private static List<Map<String, Object>> query11To15(Ctx c, int q) {
        if (q == 11) {
            return q11(c);
        }
        if (q == 12) {
            return q12(c);
        }
        if (q == 13) {
            return q13(c);
        }
        if (q == 14) {
            return q14(c);
        }
        if (q == 15) {
            return q15(c);
        }
        throw new IllegalStateException(NO_TPCH_QUERY_MSG + q);
    }

    private static List<Map<String, Object>> query16To20(Ctx c, int q) {
        if (q == 16) {
            return q16(c);
        }
        if (q == 17) {
            return q17(c);
        }
        if (q == 18) {
            return q18(c);
        }
        if (q == 19) {
            return q19(c);
        }
        if (q == 20) {
            return q20(c);
        }
        throw new IllegalStateException(NO_TPCH_QUERY_MSG + q);
    }

    private static List<Map<String, Object>> query21To22(Ctx c, int q) {
        if (q == 21) {
            return q21(c);
        }
        if (q == 22) {
            return q22(c);
        }
        throw new IllegalStateException(NO_TPCH_QUERY_MSG + q);
    }

    private static List<Map<String, Object>> q01(Ctx c) {
        Map<String, List<Map<String, Object>>> groups = new LinkedHashMap<>();
        for (Map<String, Object> l : c.lineitem) {
            if (day(l, COL_L_SHIPDATE).isAfter(Q1_CUTOFF)) {
                continue;
            }
            groups.computeIfAbsent(text(l, COL_L_RETURNFLAG) + SEP_PIPE + text(l, COL_L_LINESTATUS),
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
                BigDecimal ext = dec(l, COL_L_EXTENDEDPRICE);
                BigDecimal disc = dec(l, COL_L_DISCOUNT);
                BigDecimal afterDisc = ext.multiply(ONE.subtract(disc));
                qty = qty.add(dec(l, COL_L_QUANTITY));
                base = base.add(ext);
                discPrice = discPrice.add(afterDisc);
                charge = charge.add(afterDisc.multiply(ONE.add(dec(l, "L_TAX"))));
                sumDisc = sumDisc.add(disc);
            }
            BigDecimal n = BigDecimal.valueOf(g.size());
            out.add(r(
                    COL_L_RETURNFLAG, g.get(0).get(COL_L_RETURNFLAG),
                    COL_L_LINESTATUS, g.get(0).get(COL_L_LINESTATUS),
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
        Set<Long> europeNations = nationsInRegion(c, "EUROPE");
        Map<Long, BigDecimal> minCost = q02MinCost(c, europeNations);
        List<Map<String, Object>> out = q02Rows(c, europeNations, minCost);
        out.sort(Comparator
                .comparingDouble((Map<String, Object> m) -> dec(m, COL_S_ACCTBAL).doubleValue()).reversed()
                .thenComparing(m -> text(m, COL_N_NAME))
                .thenComparing(m -> text(m, COL_S_NAME))
                .thenComparingLong(m -> key(m, COL_P_PARTKEY)));
        return limit(out, 100);
    }

    private static Set<Long> nationsInRegion(Ctx c, String regionName) {
        Set<Long> nations = new HashSet<>();
        for (Map<String, Object> n : c.nation) {
            Map<String, Object> region = c.regionByKey.get(key(n, "N_REGIONKEY"));
            if (region != null && regionName.equals(text(region, "R_NAME"))) {
                nations.add(key(n, COL_N_NATIONKEY));
            }
        }
        return nations;
    }

    private static Map<Long, BigDecimal> q02MinCost(Ctx c, Set<Long> europeNations) {
        Map<Long, BigDecimal> minCost = new HashMap<>();
        for (Map<String, Object> p : c.part) {
            if (key(p, COL_P_SIZE) != 15 || !text(p, COL_P_TYPE).endsWith("BRASS")) {
                continue;
            }
            BigDecimal best = minEuropeanCost(c, europeNations,
                    c.partsuppsByPart.getOrDefault(key(p, COL_P_PARTKEY), List.of()));
            if (best != null) {
                minCost.put(key(p, COL_P_PARTKEY), best);
            }
        }
        return minCost;
    }

    private static BigDecimal minEuropeanCost(Ctx c, Set<Long> europeNations,
                                              List<Map<String, Object>> partsupps) {
        BigDecimal best = null;
        for (Map<String, Object> ps : partsupps) {
            Map<String, Object> s = c.supplierByKey.get(key(ps, COL_PS_SUPPKEY));
            if (s == null || !europeNations.contains(key(s, COL_S_NATIONKEY))) {
                continue;
            }
            BigDecimal cost = dec(ps, COL_PS_SUPPLYCOST);
            if (best == null || cost.compareTo(best) < 0) {
                best = cost;
            }
        }
        return best;
    }

    private static List<Map<String, Object>> q02Rows(Ctx c, Set<Long> europeNations,
                                                     Map<Long, BigDecimal> minCost) {
        List<Map<String, Object>> out = new ArrayList<>();
        for (Map.Entry<Long, BigDecimal> e : minCost.entrySet()) {
            Map<String, Object> p = c.partByKey.get(e.getKey());
            for (Map<String, Object> ps : c.partsuppsByPart.getOrDefault(e.getKey(), List.of())) {
                if (dec(ps, COL_PS_SUPPLYCOST).compareTo(e.getValue()) != 0) {
                    continue;
                }
                Map<String, Object> s = c.supplierByKey.get(key(ps, COL_PS_SUPPKEY));
                if (s == null || !europeNations.contains(key(s, COL_S_NATIONKEY))) {
                    continue;
                }
                out.add(q02Row(c, p, s));
            }
        }
        return out;
    }

    private static Map<String, Object> q02Row(Ctx c, Map<String, Object> p, Map<String, Object> s) {
        Map<String, Object> n = c.nationByKey.get(key(s, COL_S_NATIONKEY));
        return r(
                COL_S_ACCTBAL, s.get(COL_S_ACCTBAL),
                COL_S_NAME, s.get(COL_S_NAME),
                COL_N_NAME, n == null ? null : n.get(COL_N_NAME),
                COL_P_PARTKEY, p.get(COL_P_PARTKEY),
                "P_MFGR", p.get("P_MFGR"),
                COL_S_ADDRESS, s.get(COL_S_ADDRESS),
                "S_PHONE", s.get("S_PHONE"),
                COL_S_COMMENT, s.get(COL_S_COMMENT));
    }

    private static List<Map<String, Object>> q03(Ctx c) {
        Set<Long> building = new HashSet<>();
        for (Map<String, Object> cu : c.customer) {
            if ("BUILDING".equals(text(cu, "C_MKTSEGMENT"))) {
                building.add(key(cu, COL_C_CUSTKEY));
            }
        }
        Map<String, BigDecimal> revenue = new HashMap<>();
        Map<String, Map<String, Object>> keys = new HashMap<>();
        for (Map<String, Object> l : c.lineitem) {
            if (!day(l, COL_L_SHIPDATE).isAfter(D_1995_03_15)) {
                continue;
            }
            Map<String, Object> o = q03Order(c, l, building);
            if (o == null) {
                continue;
            }
            String k = String.valueOf(key(l, COL_L_ORDERKEY));
            revenue.merge(k, extDisc(l), BigDecimal::add);
            keys.putIfAbsent(k, o);
        }
        List<Map<String, Object>> out = new ArrayList<>();
        for (Map.Entry<String, BigDecimal> e : revenue.entrySet()) {
            Map<String, Object> o = keys.get(e.getKey());
            out.add(r(
                    COL_L_ORDERKEY, Long.parseLong(e.getKey()),
                    COL_REVENUE, e.getValue(),
                    COL_O_ORDERDATE, o.get(COL_O_ORDERDATE),
                    "O_SHIPPRIORITY", o.get("O_SHIPPRIORITY")));
        }
        out.sort(Comparator
                .comparing((Map<String, Object> m) -> dec(m, COL_REVENUE)).reversed()
                .thenComparing(m -> day(m, COL_O_ORDERDATE)));
        return limit(out, 10);
    }

    private static Map<String, Object> q03Order(Ctx c, Map<String, Object> l, Set<Long> building) {
        Map<String, Object> o = c.orderByKey.get(key(l, COL_L_ORDERKEY));
        if (o == null || !day(o, COL_O_ORDERDATE).isBefore(D_1995_03_15)
                || !building.contains(key(o, COL_O_CUSTKEY))) {
            return null;
        }
        return o;
    }

    private static List<Map<String, Object>> q04(Ctx c) {
        Set<Long> late = new HashSet<>();
        for (Map<String, Object> l : c.lineitem) {
            if (day(l, COL_L_COMMITDATE).isBefore(day(l, COL_L_RECEIPTDATE))) {
                late.add(key(l, COL_L_ORDERKEY));
            }
        }
        Map<String, Long> counts = new LinkedHashMap<>();
        for (Map<String, Object> o : c.orders) {
            LocalDate d = day(o, COL_O_ORDERDATE);
            if (d.isBefore(D_1993_07_01) || !d.isBefore(D_1993_10_01)
                    || !late.contains(key(o, COL_O_ORDERKEY))) {
                continue;
            }
            counts.merge(text(o, COL_O_ORDERPRIORITY), 1L, Long::sum);
        }
        List<Map<String, Object>> out = new ArrayList<>();
        for (Map.Entry<String, Long> e : counts.entrySet()) {
            out.add(r(COL_O_ORDERPRIORITY, e.getKey(), "ORDER_COUNT", e.getValue()));
        }
        out.sort(Comparator.comparing(m -> text(m, COL_O_ORDERPRIORITY)));
        return out;
    }

    private static List<Map<String, Object>> q05(Ctx c) {
        Set<Long> asia = nationsInRegion(c, "ASIA");
        Map<String, BigDecimal> revenue = new HashMap<>();
        Map<String, Object> nameByNation = new HashMap<>();
        q05Accumulate(c, asia, revenue, nameByNation);
        List<Map<String, Object>> out = new ArrayList<>();
        for (Map.Entry<String, BigDecimal> e : revenue.entrySet()) {
            out.add(r(COL_N_NAME, nameByNation.get(e.getKey()), COL_REVENUE, e.getValue()));
        }
        out.sort(Comparator.comparing((Map<String, Object> m) -> dec(m, COL_REVENUE)).reversed());
        return out;
    }

    private static void q05Accumulate(Ctx c, Set<Long> asia, Map<String, BigDecimal> revenue,
                                      Map<String, Object> nameByNation) {
        for (Map<String, Object> o : c.orders) {
            LocalDate d = day(o, COL_O_ORDERDATE);
            if (d.isBefore(D_1994_01_01) || !d.isBefore(D_1995_01_01)) {
                continue;
            }
            Map<String, Object> cu = c.customerByKey.get(key(o, COL_O_CUSTKEY));
            if (cu == null || !asia.contains(key(cu, COL_C_NATIONKEY))) {
                continue;
            }
            q05OrderLines(c, o, cu, revenue, nameByNation);
        }
    }

    private static void q05OrderLines(Ctx c, Map<String, Object> o, Map<String, Object> cu,
                                      Map<String, BigDecimal> revenue, Map<String, Object> nameByNation) {
        for (Map<String, Object> l : c.linesByOrder.getOrDefault(key(o, COL_O_ORDERKEY), List.of())) {
            Map<String, Object> s = c.supplierByKey.get(key(l, COL_L_SUPPKEY));
            if (s == null || key(s, COL_S_NATIONKEY) != key(cu, COL_C_NATIONKEY)) {
                continue;
            }
            Map<String, Object> n = c.nationByKey.get(key(cu, COL_C_NATIONKEY));
            if (n == null) {
                continue;
            }
            revenue.merge(text(n, COL_N_NAME), extDisc(l), BigDecimal::add);
            nameByNation.put(text(n, COL_N_NAME), n.get(COL_N_NAME));
        }
    }

    private static List<Map<String, Object>> q06(Ctx c) {
        BigDecimal sum = ZERO;
        boolean any = false;
        for (Map<String, Object> l : c.lineitem) {
            LocalDate d = day(l, COL_L_SHIPDATE);
            BigDecimal disc = dec(l, COL_L_DISCOUNT);
            long qty = key(l, COL_L_QUANTITY);
            if (!d.isBefore(D_1994_01_01) && d.isBefore(D_1995_01_01)
                    && disc.compareTo(new BigDecimal("0.06")) >= 0
                    && disc.compareTo(new BigDecimal("0.07")) <= 0
                    && qty >= 1 && qty <= 30) {
                sum = sum.add(dec(l, COL_L_EXTENDEDPRICE).multiply(disc));
                any = true;
            }
        }
        return List.of(r(COL_REVENUE, any ? sum : null));
    }

    private static List<Map<String, Object>> q07(Ctx c) {
        Map<String, BigDecimal> revenue = new HashMap<>();
        Map<String, Object[]> names = new HashMap<>();
        q07Accumulate(c, revenue, names);
        List<Map<String, Object>> out = q07Rows(revenue, names);
        out.sort(Comparator
                .comparing((Map<String, Object> m) -> text(m, "SUPP_NATION"))
                .thenComparing(m -> text(m, "CUST_NATION"))
                .thenComparingLong(m -> key(m, "L_YEAR")));
        return out;
    }

    private static void q07Accumulate(Ctx c, Map<String, BigDecimal> revenue, Map<String, Object[]> names) {
        for (Map<String, Object> l : c.lineitem) {
            LocalDate ship = day(l, COL_L_SHIPDATE);
            if (ship.isBefore(D_1995_01_01) || ship.isAfter(D_1996_12_31)) {
                continue;
            }
            String[] pair = q07NationPair(c, l);
            if (pair == null || !isFranceGermanyPair(pair[0], pair[1])) {
                continue;
            }
            String supp = pair[0];
            String cust = pair[1];
            String k = supp + SEP_PIPE + cust + SEP_PIPE + ship.getYear();
            revenue.merge(k, extDisc(l), BigDecimal::add);
            names.put(k, new Object[]{supp, cust, (long) ship.getYear()});
        }
    }

    private static String[] q07NationPair(Ctx c, Map<String, Object> l) {
        Map<String, Object> s = c.supplierByKey.get(key(l, COL_L_SUPPKEY));
        Map<String, Object> o = c.orderByKey.get(key(l, COL_L_ORDERKEY));
        if (s == null || o == null) {
            return null;
        }
        Map<String, Object> cu = c.customerByKey.get(key(o, COL_O_CUSTKEY));
        if (cu == null) {
            return null;
        }
        Map<String, Object> n1 = c.nationByKey.get(key(s, COL_S_NATIONKEY));
        Map<String, Object> n2 = c.nationByKey.get(key(cu, COL_C_NATIONKEY));
        if (n1 == null || n2 == null) {
            return null;
        }
        return new String[]{text(n1, COL_N_NAME), text(n2, COL_N_NAME)};
    }

    private static boolean isFranceGermanyPair(String supp, String cust) {
        return ("FRANCE".equals(supp) && NATION_GERMANY.equals(cust))
                || (NATION_GERMANY.equals(supp) && "FRANCE".equals(cust));
    }

    private static List<Map<String, Object>> q07Rows(Map<String, BigDecimal> revenue,
                                                     Map<String, Object[]> names) {
        List<Map<String, Object>> out = new ArrayList<>();
        for (Map.Entry<String, BigDecimal> e : revenue.entrySet()) {
            Object[] n = names.get(e.getKey());
            out.add(r("SUPP_NATION", n[0], "CUST_NATION", n[1], "L_YEAR", n[2], COL_REVENUE, e.getValue()));
        }
        return out;
    }

    private static List<Map<String, Object>> q08(Ctx c) {
        Map<Long, BigDecimal> volume = new HashMap<>();
        q08Accumulate(c, volume);
        List<Map<String, Object>> out = new ArrayList<>();
        for (Map.Entry<Long, BigDecimal> e : volume.entrySet()) {
            out.add(r(COL_O_YEAR, e.getKey(), "VOLUME", e.getValue()));
        }
        out.sort(Comparator.comparingLong(m -> key(m, COL_O_YEAR)));
        return out;
    }

    private static void q08Accumulate(Ctx c, Map<Long, BigDecimal> volume) {
        for (Map<String, Object> l : c.lineitem) {
            Map<String, Object> p = c.partByKey.get(key(l, COL_L_PARTKEY));
            Map<String, Object> o = c.orderByKey.get(key(l, COL_L_ORDERKEY));
            if (p == null || o == null || !"ECONOMY ANODIZED STEEL".equals(text(p, COL_P_TYPE))) {
                continue;
            }
            LocalDate orderDate = day(o, COL_O_ORDERDATE);
            if (orderDate.isBefore(D_1995_01_01) || orderDate.isAfter(D_1996_12_31)) {
                continue;
            }
            Map<String, Object> n = q08AmericaNation(c, o);
            if (n == null) {
                continue;
            }
            BigDecimal value = "BRAZIL".equals(text(n, COL_N_NAME)) ? extDisc(l) : ZERO;
            volume.merge((long) orderDate.getYear(), value, BigDecimal::add);
        }
    }

    private static Map<String, Object> q08AmericaNation(Ctx c, Map<String, Object> o) {
        Map<String, Object> cu = c.customerByKey.get(key(o, COL_O_CUSTKEY));
        if (cu == null) {
            return null;
        }
        Map<String, Object> n = c.nationByKey.get(key(cu, COL_C_NATIONKEY));
        if (n == null) {
            return null;
        }
        Map<String, Object> region = c.regionByKey.get(key(n, "N_REGIONKEY"));
        if (region == null || !"AMERICA".equals(text(region, "R_NAME"))) {
            return null;
        }
        return n;
    }

    private static List<Map<String, Object>> q09(Ctx c) {
        Map<String, BigDecimal> amount = new HashMap<>();
        Map<String, Object[]> names = new HashMap<>();
        for (Map<String, Object> l : c.lineitem) {
            Map<String, Object> p = c.partByKey.get(key(l, COL_L_PARTKEY));
            Map<String, Object> o = c.orderByKey.get(key(l, COL_L_ORDERKEY));
            Map<String, Object> s = c.supplierByKey.get(key(l, COL_L_SUPPKEY));
            Map<String, Object> ps = c.psByPartSupp.get(psKey(l, COL_L_PARTKEY, COL_L_SUPPKEY));
            if (p == null || o == null || s == null || ps == null
                    || !text(p, "P_NAME").toLowerCase(Locale.ROOT).contains("green")) {
                continue;
            }
            Map<String, Object> n = c.nationByKey.get(key(s, COL_S_NATIONKEY));
            if (n == null) {
                continue;
            }
            String nation = text(n, COL_N_NAME);
            long year = day(o, COL_O_ORDERDATE).getYear();
            String k = nation + SEP_PIPE + year;
            BigDecimal value = extDisc(l).subtract(dec(ps, COL_PS_SUPPLYCOST).multiply(dec(l, COL_L_QUANTITY)));
            amount.merge(k, value, BigDecimal::add);
            names.put(k, new Object[]{n.get(COL_N_NAME), year});
        }
        List<Map<String, Object>> out = new ArrayList<>();
        for (Map.Entry<String, BigDecimal> e : amount.entrySet()) {
            Object[] n = names.get(e.getKey());
            out.add(r(COL_N_NAME, n[0], COL_O_YEAR, n[1], "AMOUNT", e.getValue()));
        }
        out.sort(Comparator
                .comparing((Map<String, Object> m) -> text(m, COL_N_NAME))
                .thenComparingLong(m -> key(m, COL_O_YEAR)));
        return out;
    }

    private static List<Map<String, Object>> q10(Ctx c) {
        Map<Long, BigDecimal> revenue = new HashMap<>();
        Map<Long, Map<String, Object>> rows = new HashMap<>();
        for (Map<String, Object> o : c.orders) {
            LocalDate d = day(o, COL_O_ORDERDATE);
            if (d.isBefore(D_1993_01_01) || !d.isBefore(D_1993_04_01)) {
                continue;
            }
            q10OrderLines(c, o, revenue, rows);
        }
        List<Map<String, Object>> out = new ArrayList<>();
        for (Map.Entry<Long, BigDecimal> e : revenue.entrySet()) {
            Map<String, Object> row = new LinkedHashMap<>(rows.get(e.getKey()));
            row.put(COL_REVENUE, e.getValue());
            out.add(row);
        }
        out.sort(Comparator.comparing((Map<String, Object> m) -> dec(m, COL_REVENUE)).reversed());
        return limit(out, 20);
    }

    private static void q10OrderLines(Ctx c, Map<String, Object> o, Map<Long, BigDecimal> revenue,
                                      Map<Long, Map<String, Object>> rows) {
        for (Map<String, Object> l : c.linesByOrder.getOrDefault(key(o, COL_O_ORDERKEY), List.of())) {
            if (!"R".equals(text(l, COL_L_RETURNFLAG))) {
                continue;
            }
            Map<String, Object> cu = c.customerByKey.get(key(o, COL_O_CUSTKEY));
            if (cu == null) {
                continue;
            }
            Map<String, Object> n = c.nationByKey.get(key(cu, COL_C_NATIONKEY));
            long id = key(cu, COL_C_CUSTKEY);
            revenue.merge(id, extDisc(l), BigDecimal::add);
            rows.put(id, q10Row(cu, n));
        }
    }

    private static Map<String, Object> q10Row(Map<String, Object> cu, Map<String, Object> n) {
        return r(
                COL_C_CUSTKEY, cu.get(COL_C_CUSTKEY),
                COL_C_NAME, cu.get(COL_C_NAME),
                COL_REVENUE, ZERO,
                COL_C_ACCTBAL, cu.get(COL_C_ACCTBAL),
                COL_N_NAME, n == null ? null : n.get(COL_N_NAME),
                "C_ADDRESS", cu.get("C_ADDRESS"),
                COL_C_PHONE, cu.get(COL_C_PHONE),
                "C_COMMENT", cu.get("C_COMMENT"));
    }

    private static List<Map<String, Object>> q11(Ctx c) {
        Set<Long> german = new HashSet<>();
        for (Map<String, Object> s : c.supplier) {
            Map<String, Object> n = c.nationByKey.get(key(s, COL_S_NATIONKEY));
            if (n != null && NATION_GERMANY.equals(text(n, COL_N_NAME))) {
                german.add(key(s, COL_S_SUPPKEY));
            }
        }
        BigDecimal total = ZERO;
        Map<Long, BigDecimal> perPart = new HashMap<>();
        for (Map<String, Object> ps : c.partsupp) {
            if (!german.contains(key(ps, COL_PS_SUPPKEY))) {
                continue;
            }
            BigDecimal value = dec(ps, COL_PS_SUPPLYCOST).multiply(dec(ps, "PS_AVAILQTY"));
            total = total.add(value);
            perPart.merge(key(ps, COL_PS_PARTKEY), value, BigDecimal::add);
        }
        BigDecimal threshold = total.multiply(FACTOR_011);
        List<Map<String, Object>> out = new ArrayList<>();
        for (Map.Entry<Long, BigDecimal> e : perPart.entrySet()) {
            if (e.getValue().compareTo(threshold) > 0) {
                out.add(r(COL_PS_PARTKEY, e.getKey(), "VALUE", e.getValue()));
            }
        }
        out.sort(Comparator.comparing((Map<String, Object> m) -> dec(m, "VALUE")).reversed());
        return out;
    }

    private static List<Map<String, Object>> q12(Ctx c) {
        Map<String, long[]> counts = new LinkedHashMap<>();
        q12Accumulate(c, counts);
        List<Map<String, Object>> out = new ArrayList<>();
        for (Map.Entry<String, long[]> e : counts.entrySet()) {
            out.add(r(COL_L_SHIPMODE, e.getKey(), "HIGH_LINE_COUNT", e.getValue()[0],
                    "LOW_LINE_COUNT", e.getValue()[1]));
        }
        out.sort(Comparator.comparing(m -> text(m, COL_L_SHIPMODE)));
        return out;
    }

    private static void q12Accumulate(Ctx c, Map<String, long[]> counts) {
        for (Map<String, Object> l : c.lineitem) {
            if (!isQ12Line(l)) {
                continue;
            }
            Map<String, Object> o = c.orderByKey.get(key(l, COL_L_ORDERKEY));
            if (o == null) {
                continue;
            }
            q12Count(counts, text(l, COL_L_SHIPMODE), o);
        }
    }

    private static boolean isQ12Line(Map<String, Object> l) {
        String mode = text(l, COL_L_SHIPMODE);
        return ("MAIL".equals(mode) || "SHIP".equals(mode))
                && day(l, COL_L_COMMITDATE).isBefore(day(l, COL_L_RECEIPTDATE))
                && day(l, COL_L_SHIPDATE).isBefore(day(l, COL_L_COMMITDATE))
                && !day(l, COL_L_RECEIPTDATE).isBefore(D_1994_01_01)
                && day(l, COL_L_RECEIPTDATE).isBefore(D_1995_01_01);
    }

    private static void q12Count(Map<String, long[]> counts, String mode, Map<String, Object> o) {
        String priority = text(o, COL_O_ORDERPRIORITY);
        boolean high = "1-URGENT".equals(priority) || "2-HIGH".equals(priority);
        long[] pair = counts.computeIfAbsent(mode, k -> new long[2]);
        pair[0] += high ? 1 : 0;
        pair[1] += high ? 0 : 1;
    }

    private static List<Map<String, Object>> q13(Ctx c) {
        Map<Long, Long> perCustomer = new HashMap<>();
        for (Map<String, Object> cu : c.customer) {
            long count = 0;
            for (Map<String, Object> o : c.ordersByCust.getOrDefault(key(cu, COL_C_CUSTKEY), List.of())) {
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
            LocalDate ship = day(l, COL_L_SHIPDATE);
            if (ship.isBefore(D_1994_01_01) || !ship.isBefore(D_1994_02_01)) {
                continue;
            }
            Map<String, Object> p = c.partByKey.get(key(l, COL_L_PARTKEY));
            if (p == null) {
                continue;
            }
            BigDecimal value = extDisc(l);
            total = total.add(value);
            if (text(p, COL_P_TYPE).startsWith("PROMO")) {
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
            LocalDate ship = day(l, COL_L_SHIPDATE);
            if (ship.isBefore(D_1994_01_01) || !ship.isBefore(D_1995_01_01)) {
                continue;
            }
            revenue.merge(key(l, COL_L_SUPPKEY), extDisc(l), BigDecimal::add);
        }
        List<Map<String, Object>> out = new ArrayList<>();
        for (Map.Entry<Long, BigDecimal> e : revenue.entrySet()) {
            out.add(r(COL_L_SUPPKEY, e.getKey(), "TOTAL_REVENUE", e.getValue()));
        }
        out.sort(Comparator.comparing((Map<String, Object> m) -> dec(m, "TOTAL_REVENUE")).reversed());
        return limit(out, 10);
    }

    private static List<Map<String, Object>> q16(Ctx c) {
        Set<Long> complainers = new HashSet<>();
        for (Map<String, Object> s : c.supplier) {
            if (customerComplaint(text(s, COL_S_COMMENT))) {
                complainers.add(key(s, COL_S_SUPPKEY));
            }
        }
        Map<String, Set<Long>> suppliers = new HashMap<>();
        Map<String, Object[]> values = new HashMap<>();
        for (Map<String, Object> ps : c.partsupp) {
            Map<String, Object> p = c.partByKey.get(key(ps, COL_PS_PARTKEY));
            long supp = key(ps, COL_PS_SUPPKEY);
            if (!isQ16Candidate(p, supp, complainers)) {
                continue;
            }
            String k = text(p, COL_P_BRAND) + SEP_PIPE + text(p, COL_P_TYPE) + SEP_PIPE + key(p, COL_P_SIZE);
            suppliers.computeIfAbsent(k, x -> new HashSet<>()).add(supp);
            values.put(k, new Object[]{p.get(COL_P_BRAND), p.get(COL_P_TYPE), p.get(COL_P_SIZE)});
        }
        return q16Rows(suppliers, values);
    }

    private static List<Map<String, Object>> q16Rows(Map<String, Set<Long>> suppliers,
                                                     Map<String, Object[]> values) {
        List<Map<String, Object>> out = new ArrayList<>();
        for (Map.Entry<String, Set<Long>> e : suppliers.entrySet()) {
            Object[] v = values.get(e.getKey());
            out.add(r(COL_P_BRAND, v[0], COL_P_TYPE, v[1], COL_P_SIZE, v[2],
                    "SUPPLIER_CNT", (long) e.getValue().size()));
        }
        out.sort(Comparator
                .comparing((Map<String, Object> m) -> key(m, "SUPPLIER_CNT")).reversed()
                .thenComparing(m -> text(m, COL_P_BRAND))
                .thenComparing(m -> text(m, COL_P_TYPE))
                .thenComparingLong(m -> key(m, COL_P_SIZE)));
        return out;
    }

    private static boolean isQ16Candidate(Map<String, Object> p, long supp, Set<Long> complainers) {
        return p != null
                && !"BRAND#45".equals(text(p, COL_P_BRAND))
                && !text(p, COL_P_TYPE).startsWith("MEDIUM POLISHED")
                && Q16_SIZES.contains(String.valueOf(key(p, COL_P_SIZE)))
                && !complainers.contains(supp);
    }

    private static List<Map<String, Object>> q17(Ctx c) {
        BigDecimal sum = ZERO;
        for (Map<String, Object> p : c.part) {
            if (!"Brand#23".equals(text(p, COL_P_BRAND)) || !"MED BOX".equals(text(p, "P_CONTAINER"))) {
                continue;
            }
            List<Map<String, Object>> lines = c.linesByPart.getOrDefault(key(p, COL_P_PARTKEY), List.of());
            if (lines.isEmpty()) {
                continue;
            }
            sum = sum.add(q17PartSum(lines));
        }
        return List.of(r("AVG_YEARLY", sum.divide(new BigDecimal("7.0"), DIV_SCALE, RoundingMode.HALF_UP)));
    }

    private static BigDecimal q17PartSum(List<Map<String, Object>> lines) {
        BigDecimal qtySum = ZERO;
        for (Map<String, Object> l : lines) {
            qtySum = qtySum.add(dec(l, COL_L_QUANTITY));
        }
        BigDecimal average = qtySum.divide(BigDecimal.valueOf(lines.size()), DIV_SCALE, RoundingMode.HALF_UP);
        BigDecimal threshold = average.multiply(FACTOR_02);
        BigDecimal sum = ZERO;
        for (Map<String, Object> l : lines) {
            if (dec(l, COL_L_QUANTITY).compareTo(threshold) < 0) {
                sum = sum.add(dec(l, COL_L_EXTENDEDPRICE));
            }
        }
        return sum;
    }

    private static List<Map<String, Object>> q18(Ctx c) {
        List<Long> bigOrders = new ArrayList<>();
        Map<Long, BigDecimal> totals = new HashMap<>();
        for (Map.Entry<Long, List<Map<String, Object>>> e : c.linesByOrder.entrySet()) {
            BigDecimal sum = ZERO;
            for (Map<String, Object> l : e.getValue()) {
                sum = sum.add(dec(l, COL_L_QUANTITY));
            }
            totals.put(e.getKey(), sum);
            if (sum.compareTo(BigDecimal.valueOf(300)) > 0) {
                bigOrders.add(e.getKey());
            }
        }
        List<Map<String, Object>> out = new ArrayList<>();
        for (Long orderKey : bigOrders) {
            Map<String, Object> o = c.orderByKey.get(orderKey);
            Map<String, Object> cu = o == null ? null : c.customerByKey.get(key(o, COL_O_CUSTKEY));
            if (cu == null) {
                continue;
            }
            out.add(r(
                    COL_C_NAME, cu.get(COL_C_NAME),
                    COL_C_CUSTKEY, cu.get(COL_C_CUSTKEY),
                    COL_O_ORDERKEY, o.get(COL_O_ORDERKEY),
                    COL_O_ORDERDATE, o.get(COL_O_ORDERDATE),
                    COL_O_TOTALPRICE, o.get(COL_O_TOTALPRICE),
                    "TOTAL_QUANTITY", totals.get(orderKey)));
        }
        out.sort(Comparator
                .comparing((Map<String, Object> m) -> dec(m, COL_O_TOTALPRICE)).reversed()
                .thenComparing(m -> day(m, COL_O_ORDERDATE)));
        return limit(out, 100);
    }

    private static List<Map<String, Object>> q19(Ctx c) {
        BigDecimal sum = ZERO;
        boolean any = false;
        for (Map<String, Object> l : c.lineitem) {
            Map<String, Object> p = c.partByKey.get(key(l, COL_L_PARTKEY));
            if (p == null || !isQ19Line(l, p)) {
                continue;
            }
            sum = sum.add(extDisc(l));
            any = true;
        }
        return List.of(r(COL_REVENUE, any ? sum : null));
    }

    private static boolean isQ19Line(Map<String, Object> l, Map<String, Object> p) {
        boolean mode = "AIR".equals(text(l, COL_L_SHIPMODE)) || "AIR REG".equals(text(l, COL_L_SHIPMODE));
        boolean instruct = "DELIVER IN PERSON".equals(text(l, "L_SHIPINSTRUCT"));
        if (!mode || !instruct) {
            return false;
        }
        String brand = text(p, COL_P_BRAND);
        long qty = key(l, COL_L_QUANTITY);
        long size = key(p, COL_P_SIZE);
        String container = text(p, "P_CONTAINER");
        boolean b1 = "Brand#12".equals(brand)
                && in(container, "SM CASE", "SM BOX", "SM PACK", "SM PKG")
                && qty >= 1 && qty <= 11 && size >= 1 && size <= 5;
        boolean b2 = "Brand#23".equals(brand)
                && in(container, "MED BAG", "MED BOX", "MED PKG", "MED PACK")
                && qty >= 10 && qty <= 20 && size >= 1 && size <= 10;
        boolean b3 = "Brand#34".equals(brand)
                && in(container, "LG CASE", "LG BOX", "LG PACK", "LG PKG")
                && qty >= 20 && qty <= 30 && size >= 1 && size <= 15;
        return b1 || b2 || b3;
    }

    private static List<Map<String, Object>> q20(Ctx c) {
        Long canada = q20Canada(c);
        Map<String, Map<String, Object>> byName = new LinkedHashMap<>();
        for (Map<String, Object> ps : c.partsupp) {
            Map<String, Object> p = c.partByKey.get(key(ps, COL_PS_PARTKEY));
            Map<String, Object> s = c.supplierByKey.get(key(ps, COL_PS_SUPPKEY));
            if (!isQ20PartSupp(p, s, canada)) {
                continue;
            }
            BigDecimal qty = q20ShippedQuantity(c, ps);
            if (dec(ps, "PS_AVAILQTY").compareTo(qty.multiply(FACTOR_05)) > 0) {
                String name = text(s, COL_S_NAME);
                byName.putIfAbsent(name, r(COL_S_NAME, s.get(COL_S_NAME), COL_S_ADDRESS, s.get(COL_S_ADDRESS)));
            }
        }
        List<Map<String, Object>> out = new ArrayList<>(byName.values());
        out.sort(Comparator.comparing(m -> text(m, COL_S_NAME)));
        return out;
    }

    private static Long q20Canada(Ctx c) {
        for (Map<String, Object> n : c.nation) {
            if ("CANADA".equals(text(n, COL_N_NAME))) {
                return key(n, COL_N_NATIONKEY);
            }
        }
        return null;
    }

    private static boolean isQ20PartSupp(Map<String, Object> p, Map<String, Object> s, Long canada) {
        return p != null && s != null && text(p, "P_NAME").startsWith("forest")
                && canada != null && key(s, COL_S_NATIONKEY) == canada;
    }

    private static BigDecimal q20ShippedQuantity(Ctx c, Map<String, Object> ps) {
        BigDecimal qty = ZERO;
        for (Map<String, Object> l : c.linesByPartSupp.getOrDefault(
                psKey(ps, COL_PS_PARTKEY, COL_PS_SUPPKEY), List.of())) {
            LocalDate ship = day(l, COL_L_SHIPDATE);
            if (!ship.isBefore(D_1994_01_01) && ship.isBefore(D_1995_01_01)) {
                qty = qty.add(dec(l, COL_L_QUANTITY));
            }
        }
        return qty;
    }

    private static List<Map<String, Object>> q21(Ctx c) {
        Set<Long> saudi = q21SaudiSuppliers(c);
        Map<String, Long> counts = new LinkedHashMap<>();
        Map<String, Object> names = new HashMap<>();
        for (Map<String, Object> l : c.lineitem) {
            long supp = key(l, COL_L_SUPPKEY);
            if (!saudi.contains(supp) || !day(l, COL_L_RECEIPTDATE).isAfter(day(l, COL_L_COMMITDATE))) {
                continue;
            }
            Map<String, Object> o = c.orderByKey.get(key(l, COL_L_ORDERKEY));
            if (o == null || !"F".equals(text(o, "O_ORDERSTATUS"))) {
                continue;
            }
            List<Map<String, Object>> siblings = c.linesByOrder.getOrDefault(key(l, COL_L_ORDERKEY), List.of());
            if (!q21HasOtherNonLateSibling(siblings, supp)) {
                continue;
            }
            Map<String, Object> s = c.supplierByKey.get(supp);
            String name = text(s, COL_S_NAME);
            counts.merge(name, 1L, Long::sum);
            names.put(name, s.get(COL_S_NAME));
        }
        return q21Rows(counts, names);
    }

    private static Set<Long> q21SaudiSuppliers(Ctx c) {
        Set<Long> saudi = new HashSet<>();
        for (Map<String, Object> s : c.supplier) {
            Map<String, Object> n = c.nationByKey.get(key(s, COL_S_NATIONKEY));
            if (n != null && "SAUDI ARABIA".equals(text(n, COL_N_NAME))) {
                saudi.add(key(s, COL_S_SUPPKEY));
            }
        }
        return saudi;
    }

    private static boolean q21HasOtherNonLateSibling(List<Map<String, Object>> siblings, long supp) {
        boolean other = false;
        for (Map<String, Object> otherLine : siblings) {
            if (key(otherLine, COL_L_SUPPKEY) == supp) {
                continue;
            }
            other = true;
            if (day(otherLine, COL_L_RECEIPTDATE).isAfter(day(otherLine, COL_L_COMMITDATE))) {
                return false;
            }
        }
        return other;
    }

    private static List<Map<String, Object>> q21Rows(Map<String, Long> counts, Map<String, Object> names) {
        List<Map<String, Object>> out = new ArrayList<>();
        for (Map.Entry<String, Long> e : counts.entrySet()) {
            out.add(r(COL_S_NAME, names.get(e.getKey()), "NUMWAIT", e.getValue()));
        }
        out.sort(Comparator
                .comparing((Map<String, Object> m) -> key(m, "NUMWAIT")).reversed()
                .thenComparing(m -> text(m, COL_S_NAME)));
        return limit(out, 100);
    }

    private static List<Map<String, Object>> q22(Ctx c) {
        BigDecimal average = q22PositiveAverage(c.customer);
        return q22Rows(c, average);
    }

    private static BigDecimal q22PositiveAverage(List<Map<String, Object>> customers) {
        BigDecimal sumPositive = ZERO;
        long countPositive = 0;
        for (Map<String, Object> cu : customers) {
            String code = countryCode(text(cu, COL_C_PHONE));
            BigDecimal bal = dec(cu, COL_C_ACCTBAL);
            if (Q22_CODES.contains(code) && bal.compareTo(ZERO) > 0) {
                sumPositive = sumPositive.add(bal);
                countPositive++;
            }
        }
        return countPositive == 0 ? ZERO
                : sumPositive.divide(BigDecimal.valueOf(countPositive), DIV_SCALE, RoundingMode.HALF_UP);
    }

    private static List<Map<String, Object>> q22Rows(Ctx c, BigDecimal average) {
        Set<Long> withOrders = new HashSet<>();
        for (Map<String, Object> o : c.orders) {
            withOrders.add(key(o, COL_O_CUSTKEY));
        }
        Map<String, long[]> counts = new LinkedHashMap<>();
        Map<String, BigDecimal> totals = new HashMap<>();
        Map<String, String> codes = new HashMap<>();
        for (Map<String, Object> cu : c.customer) {
            String code = countryCode(text(cu, COL_C_PHONE));
            BigDecimal bal = dec(cu, COL_C_ACCTBAL);
            if (!Q22_CODES.contains(code) || bal.compareTo(average) <= 0
                    || withOrders.contains(key(cu, COL_C_CUSTKEY))) {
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
        if (comment == null) {
            return false;
        }
        int i = comment.indexOf("special");
        return i >= 0 && comment.indexOf("requests", i) >= 0;
    }

    private static boolean customerComplaint(String comment) {
        if (comment == null) {
            return false;
        }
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
        return dec(line, COL_L_EXTENDEDPRICE).multiply(ONE.subtract(dec(line, COL_L_DISCOUNT)));
    }

    private static String psKey(Map<String, Object> row, String partColumn, String suppColumn) {
        return key(row, partColumn) + ":" + key(row, suppColumn);
    }

    private static long key(Map<String, Object> row, String column) {
        return ((Number) row.get(column)).longValue();
    }

    private static String text(Map<String, Object> row, String column) {
        Object value = row.get(column);
        // Prompt 50 (java:S2259): callers chain .toLowerCase()/.startsWith()
        // directly on this value; an absent column yields an empty string
        // instead of a nullable reference.
        return value == null ? "" : value.toString();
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
            index(nation, COL_N_NATIONKEY, nationByKey);
            index(part, COL_P_PARTKEY, partByKey);
            index(supplier, COL_S_SUPPKEY, supplierByKey);
            index(customer, COL_C_CUSTKEY, customerByKey);
            index(orders, COL_O_ORDERKEY, orderByKey);
            group(orders, COL_O_CUSTKEY, ordersByCust);
            group(linesByOrder, lineitem, COL_L_ORDERKEY);
            group(linesByPart, lineitem, COL_L_PARTKEY);
            group(partsuppsByPart, partsupp, COL_PS_PARTKEY);
            for (Map<String, Object> ps : partsupp) {
                psByPartSupp.put(psKey(ps, COL_PS_PARTKEY, COL_PS_SUPPKEY), ps);
            }
            for (Map<String, Object> l : lineitem) {
                linesByPartSupp.computeIfAbsent(psKey(l, COL_L_PARTKEY, COL_L_SUPPKEY),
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
