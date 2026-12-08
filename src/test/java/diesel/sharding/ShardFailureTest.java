package diesel.sharding;

import diesel.tx.DistributedTransactionException;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;

import java.nio.file.Files;
import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Tag("network")
@Isolated
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class ShardFailureTest {
    @TempDir
    static Path tempDir;

    private static ShardCluster cluster;
    private static ShardedTableDefinition definition;
    private static String key0;
    private static String key1;

    @BeforeAll
    static void setUp() throws Exception {
        cluster = ShardCluster.start(tempDir, 2);
        cluster.coordinator().executeQuery("CREATE SHARDED TABLE fail_items (id LONG PRIMARY KEY, user_id STRING) "
                + "WITH (sharding_key=user_id, shard_count=2, nodes='" + cluster.nodeSpec() + "')", null);
        definition = cluster.coordinator().getShardMap().get("FAIL_ITEMS");
        key0 = ShardCreateTest.valueForShard(0, 2);
        key1 = ShardCreateTest.valueForShard(1, 2);
    }

    @AfterAll
    static void tearDown() {
        if (cluster != null) {
            cluster.close();
        }
    }

    @Test
    void unavailableShardAbortsTheWholeTransaction() throws Exception {
        cluster.stopNode(1);
        cluster.coordinator().getShardManager().disconnectNode("node-2");
        assertThrows(DistributedTransactionException.class, () -> cluster.coordinator().executeQuery(
                "INSERT INTO fail_items (id, user_id) VALUES (1, '" + key0 + "'), (2, '" + key1 + "')", null));
        assertEquals(0L, cluster.countOnNode(0, definition.placementFor(key0).getPhysicalTable()));
        String log = Files.readString(tempDir.resolve("coordinator").resolve("2pc-coordinator.log"));
        assertTrue(log.contains("ABORTED"), log);
        assertTrue(cluster.coordinator().getTwoPhaseCoordinator().log().incomplete().isEmpty());
    }
}
