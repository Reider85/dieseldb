package diesel.sharding;

import diesel.tx.CoordinatorLog;
import diesel.tx.CoordinatorState;
import diesel.tx.HeuristicDecision;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Tag("network")
@Isolated
class LogPersistTest {
    @TempDir
    Path tempDir;

    @Test
    void logSurvivesReopenWithStateParticipantsAndDecision() throws Exception {
        Path path = tempDir.resolve("nested/2pc-coordinator.log");
        CoordinatorLog log = new CoordinatorLog(path);
        String gid = "GID-PERSIST-1";
        log.begin(gid, List.of("node-1", "node-2"));
        log.state(gid, CoordinatorState.PREPARED);
        log.state(gid, CoordinatorState.COMMITTING);

        CoordinatorLog reopened = new CoordinatorLog(path);
        assertEquals(CoordinatorState.COMMITTING, reopened.stateOf(gid));
        assertEquals(List.of("node-1", "node-2"), reopened.participants(gid));
        assertEquals(List.of(gid), reopened.incomplete());

        reopened.heuristic(gid, HeuristicDecision.COMMIT);
        reopened.close();

        CoordinatorLog third = new CoordinatorLog(path);
        assertEquals(CoordinatorState.HEURISTIC, third.stateOf(gid));
        assertEquals(HeuristicDecision.COMMIT, third.decisionOf(gid));
        assertTrue(third.incomplete().isEmpty());

        String content = Files.readString(path);
        assertTrue(content.contains("COMMITTING"));
        assertTrue(content.contains("|HEURISTIC|node-1,node-2|COMMIT"));
    }
}
