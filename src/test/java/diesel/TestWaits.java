package diesel;

/**
 * Test wait utilities.
 *
 * <p>State-dependent waits should use {@link diesel.TestWaitHelper#waitForCondition}
 * (Awaitility-backed). The {@link #sleepForTiming(long)} helper isolates the few
 * fixed-duration sleeps that are part of the test's timing semantics (reaper
 * intervals, timestamp separation, benchmark workload duration, GC settling)
 * and therefore cannot be replaced by polling an observable condition.
 */
public final class TestWaits {

    private TestWaits() {
    }

    /**
     * Sleeps for an intentional, timing-sensitive wait with no pollable state.
     * Suppressed because this is the single isolated sleep primitive in tests;
     * all synchronous waits must go through Awaitility instead.
     */
    @SuppressWarnings("java:S2925")
    public static void sleepForTiming(long millis) throws InterruptedException {
        Thread.sleep(millis);
    }
}
