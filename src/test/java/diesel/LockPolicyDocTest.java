package diesel;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertTrue;

/** prompt4 #147: the policy guide documents all four choices and when to use them. */
@Tag("concurrency")
class LockPolicyDocTest {

    private static final Path DOC = Path.of("docs", "concurrency", "deadlock-prevention.md");

    @Test
    void documentationExplainsEveryPolicyAndSelectionRules() throws IOException {
        assertTrue(Files.exists(DOC), "policy guide must exist");
        String text = Files.readString(DOC).toLowerCase(java.util.Locale.ROOT);

        for (String policy : new String[]{"detection", "wait_die", "wound_wait", "no_wait"}) {
            assertTrue(text.contains(policy), "guide must describe " + policy);
        }
        assertTrue(text.contains("lock.prevention.policy"));
        assertTrue(text.contains("when to use which") && text.contains("recommended"),
                "guide must give a selection recommendation");
        assertTrue(text.contains("serializationfailureexception")
                && text.contains("transactionabortedexception"),
                "guide must document the exception behaviour of each path");
        assertTrue(text.contains("benchmarks/lock_policy_comparison.md"),
                "guide must link the comparison report");
    }
}
