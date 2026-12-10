package diesel.optimizer;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

import java.util.Map;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

@Tag("query")
class PlanFeedbackUnitTest {

    @Test
    void rowRoundTripPreservesKeyAndCounts() {
        PlanFeedback feedback = new PlanFeedback("SELECT ? FROM T", RuntimeStats.SCAN,
                "T", 100L, 2100L, 1_700_000_000_123L);
        Map<String, Object> row = feedback.toRow();
        assertEquals("SELECT ? FROM T", row.get(PlanFeedback.COL_QUERY_HASH));
        assertEquals("scan", row.get(PlanFeedback.COL_OPERATOR));
        assertEquals("2100", row.get(PlanFeedback.COL_ACTUAL_ROWS));
        assertEquals(feedback, PlanFeedback.fromRow(row));
        assertNull(PlanFeedback.fromRow(Map.of(PlanFeedback.COL_QUERY_HASH, "q")));
    }

    @Test
    void correctionFactorIsClampedAndDecaysLinearly() {
        PlanFeedback feedback = new PlanFeedback("q", RuntimeStats.SCAN, "T", 100, 2100, 0L);
        long day = 86_400_000L;
        assertEquals(10.0, feedback.correctionFactor(0L, 90L, 10.0), 0.001);
        assertEquals(5.5, feedback.correctionFactor(45 * day, 90L, 10.0), 0.001);
        assertEquals(1.0, feedback.correctionFactor(90 * day, 90L, 10.0), 0.001);
        assertEquals(1.0, feedback.correctionFactor(91 * day, 90L, 10.0), 0.001);
    }
}
