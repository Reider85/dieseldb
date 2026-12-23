package diesel;

import diesel.materializedview.CreateMaterializedViewQuery;
import diesel.materializedview.RefreshMaterializedViewQuery;
import diesel.materializedview.RefreshPolicy;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Tag("query")
class RefreshStrategyParserTest {

    @TempDir
    Path tempDir;

    private Database database;

    @BeforeEach
    void setUp() {
        database = new Database(tempDir.toString());
    }

    @AfterEach
    void tearDown() {
        if (database != null) {
            database.close();
            database = null;
        }
    }

    @Test
    void parsesOnCommitPolicyBeforeAs() {
        CreateMaterializedViewQuery query = (CreateMaterializedViewQuery) (Query<?>) new QueryParser()
                .parse("CREATE MATERIALIZED VIEW mv REFRESH ON COMMIT AS SELECT id FROM src", database);
        assertEquals(RefreshPolicy.ON_COMMIT, query.getPolicy());
        assertEquals("SELECT id FROM src", query.getSelectSql());
    }

    @Test
    void parsesEveryPolicyWithQuotedInterval() {
        CreateMaterializedViewQuery query = (CreateMaterializedViewQuery) (Query<?>) new QueryParser()
                .parse("CREATE MATERIALIZED VIEW mv refresh every '1 hour' as select id from src", database);
        assertEquals(RefreshPolicy.EVERY, query.getPolicy(),
                "sql=" + query.getSelectSql() + ", interval=" + query.getRefreshInterval());
        assertEquals("1 hour", query.getRefreshInterval());
    }

    @Test
    void parsesConcurrentRefresh() {
        RefreshMaterializedViewQuery query = (RefreshMaterializedViewQuery) (Query<?>) new QueryParser()
                .parse("REFRESH MATERIALIZED VIEW mv CONCURRENTLY", database);
        assertTrue(query.isConcurrent());
        RefreshMaterializedViewQuery plain = (RefreshMaterializedViewQuery) (Query<?>) new QueryParser()
                .parse("REFRESH MATERIALIZED VIEW mv;", database);
        assertFalse(plain.isConcurrent());
    }

    @Test
    void rejectsUnknownRefreshClauses() {
        assertThrows(IllegalArgumentException.class, () -> new QueryParser()
                .parse("REFRESH MATERIALIZED VIEW mv WITH NO DATA", database));
        assertThrows(IllegalArgumentException.class, () -> new QueryParser()
                .parse("CREATE MATERIALIZED VIEW mv REFRESH EVERY 'soon' AS SELECT id FROM src", database));
    }
}
