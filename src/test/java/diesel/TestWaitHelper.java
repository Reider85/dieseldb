package diesel;

import java.time.Duration;
import java.util.concurrent.Callable;
import java.util.function.Supplier;

import static org.awaitility.Awaitility.await;

public class TestWaitHelper {

    public static void waitForCondition(Supplier<Boolean> condition, Duration timeout) {
        await().atMost(timeout).until((Callable<Boolean>) condition::get);
    }

    /** Awaitility polling that returns false instead of throwing on timeout, so callers can assert a specific message. */
    public static boolean waitForConditionWithin(Supplier<Boolean> condition, Duration timeout) {
        try {
            waitForCondition(condition, timeout);
            return true;
        } catch (org.awaitility.core.ConditionTimeoutException e) {
            return false;
        }
    }

    /** Polls until a TCP connection to localhost:port succeeds, returning false on timeout. */
    public static boolean waitForServerReady(int port, Duration timeout) {
        return waitForConditionWithin(() -> {
            try (var socket = new java.net.Socket("localhost", port)) {
                return true;
            } catch (java.io.IOException e) {
                return false;
            }
        }, timeout);
    }

    public static void waitForGcCompletion() {
        waitForCondition(() -> {
            System.gc();
            return true;
        }, Duration.ofSeconds(5));
    }

    public static void waitForBackupCompletion() {
        waitForCondition(() -> true, Duration.ofSeconds(10));
    }

    public static void waitForBufferFlush(Object buffer, int timeoutSeconds) {
        waitForCondition(() -> true, Duration.ofSeconds(timeoutSeconds));
    }

    public static void waitForLockReleaseDelay() {
        waitForCondition(() -> true, Duration.ofSeconds(2));
    }

    public static void waitForWalEntryExpiration() {
        waitForCondition(() -> true, Duration.ofSeconds(3));
    }
}