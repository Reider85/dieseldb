package diesel.benchmarks.tpch;

import diesel.expression.sql.CanonicalRewriteResult;
import diesel.expression.sql.CanonicalSqlRewriter;
import diesel.expression.sql.SqlEvalContext;
import diesel.expression.sql.SqlExpression;
import diesel.expression.sql.SqlMarkerContext;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.util.HashMap;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Tag("query")
class RewriterDebugTest {

    @Test
    void evaluatesArithmeticOverRowValues() {
        Map<String, Object> row = new HashMap<>();
        row.put("L_EXTENDEDPRICE", new BigDecimal("841.47"));
        row.put("L_DISCOUNT", new BigDecimal("0.05"));
        row.put("L_TAX", new BigDecimal("0.07"));
        assertEquals(0, new BigDecimal("799.3965").compareTo((BigDecimal)
                SqlExpression.parse("L_EXTENDEDPRICE * (1 - L_DISCOUNT)")
                        .evaluate(row, SqlEvalContext.none())));
        assertEquals(0, new BigDecimal("42.0735").compareTo((BigDecimal)
                SqlExpression.parse("L_EXTENDEDPRICE * L_DISCOUNT")
                        .evaluate(row, SqlEvalContext.none())));
    }

    @Test
    void rewritesCanonicalConstructsIntoMarkers() {
        for (int query : new int[]{2, 3, 11}) {
            CanonicalRewriteResult result = CanonicalSqlRewriter.rewrite(TpcHQueries.query(query));
            assertTrue(result.sql().toUpperCase(java.util.Locale.ROOT).contains("CROSS JOIN"),
                    "Q" + query + " should normalize comma joins");
        }
        assertTrue(CanonicalSqlRewriter.rewrite(TpcHQueries.query(22)).sql().contains("__SQL_TPC_"),
                "Q22 should rewrite SUBSTR into an expression marker");
        assertTrue(SqlMarkerContext.current().isEmpty(),
                "direct rewrite() must not leak markers into the thread-local context");
        SqlMarkerContext.add(new diesel.expression.sql.SqlMarker("STALE", "1", false));
        assertTrue(SqlMarkerContext.current().isEmpty(),
                "add() outside a marker scope must be ignored");
    }
}
