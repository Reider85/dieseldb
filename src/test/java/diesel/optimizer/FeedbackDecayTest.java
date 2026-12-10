package diesel.optimizer;

import static java.time.temporal.ChronoUnit.DAYS;
import static org.junit.jupiter.api.Assertions.assertEquals;

import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

@Tag("query-full")
class FeedbackDecayTest {

    private static final Instant BASE = Instant.parse("2026-01-01T00:00:00Z");

    @Test
    void oldFeedbackWeightDecreases() {
        PlanFeedbackStore store = storeAt(BASE);
        assertEquals(10.0, store.factor("q", RuntimeStats.SCAN, "T"), 0.001);

        store.setClockForTest(Clock.fixed(BASE.plus(45, DAYS), ZoneOffset.UTC));
        assertEquals(5.5, store.factor("q", RuntimeStats.SCAN, "T"), 0.001);

        store.setClockForTest(Clock.fixed(BASE.plus(89, DAYS), ZoneOffset.UTC));
        double atEightyNineDays = store.factor("q", RuntimeStats.SCAN, "T");
        assertEquals(1.0 + 9.0 / 90.0, atEightyNineDays, 0.001);
    }

    @Test
    void feedbackAtNinetyDaysIsIgnoredAndPurged() {
        PlanFeedbackStore store = storeAt(BASE);
        store.setClockForTest(Clock.fixed(BASE.plus(91, DAYS), ZoneOffset.UTC));
        assertEquals(1.0, store.factor("q", RuntimeStats.SCAN, "T"), 0.001);
        assertEquals(0, store.size());
    }

    private static PlanFeedbackStore storeAt(Instant now) {
        PlanFeedbackStore store = new PlanFeedbackStore();
        store.setClockForTest(Clock.fixed(now, ZoneOffset.UTC));
        store.loadFrom(List.of(new PlanFeedback("q", RuntimeStats.SCAN, "T", 100, 2100,
                BASE.toEpochMilli())));
        return store;
    }
}
