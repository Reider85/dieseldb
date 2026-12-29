package diesel;

import diesel.concurrency.TransactionAbortedException;
import diesel.concurrency.TransactionRetry;
import diesel.fts.Tokenizer;
import diesel.optimizer.RuntimeStatisticsCollector;
import diesel.optimizer.RuntimeStats;
import diesel.security.column.MaskingPolicy;
import diesel.storage.json.JsonPathResolver;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.List;
import java.util.TreeMap;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * Regression coverage for SonarQube java:S2259 (null pointer dereference):
 * nullable inputs and nullable-returning helpers must fail or degrade cleanly
 * instead of throwing an unexpected NullPointerException.
 */
@Tag("query")
class NullHardeningS2259Test {

    @TempDir
    Path tempDir;

    private Database database;

    @AfterEach
    void tearDown() {
        if (database != null) {
            database.close();
            database = null;
        }
    }

    @Test
    void runtimeStatisticsHandlesNullTable() {
        assertEquals(0L, RuntimeStatisticsCollector.estimatedRows(null, RuntimeStats.SCAN));
    }

    @Test
    void jsonPathQualifiedResolutionHandlesNullPath() {
        TreeMap<String, Integer> index = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
        index.put("A", 0);
        index.put("B", 1);
        JsonPathResolver.SchemaIndex schemaIndex =
                new JsonPathResolver.SchemaIndex(List.of("A", "B"), index);

        assertEquals(JsonPathResolver.UNRESOLVED,
                schemaIndex.resolveQualified(null));
        assertEquals(JsonPathResolver.UNRESOLVED,
                JsonPathResolver.resolveQualified(List.of("A", "B"), null));
        assertEquals(0, schemaIndex.resolveQualified("T.A").columnIndex());
    }

    @Test
    void tokenizerStemHandlesNullTerm() {
        Tokenizer tokenizer = new Tokenizer(diesel.fts.Language.EN);
        assertEquals("", tokenizer.stem(null));
        assertEquals(List.of(), tokenizer.lexemes(null));
    }

    @Test
    void transactionRetryRethrowsTheLastAbort() {
        TransactionAbortedException thrown = assertThrows(TransactionAbortedException.class,
                () -> TransactionRetry.withRetry(() -> {
                    throw new TransactionAbortedException(42L, "NO_WAIT");
                }, 2, 1L));
        assertEquals(42L, thrown.getAbortedTxid());
        assertEquals("NO_WAIT", thrown.getPolicy());
    }

    @Test
    void maskingPolicyRejectsMalformedExpressionsWithoutNpe() {
        assertThrows(IllegalArgumentException.class,
                () -> new MaskingPolicy("p", "t", "c", "NOT_A_CASE_EXPRESSION"));
        MaskingPolicy valid = new MaskingPolicy("p", "t", "c",
                "case when current_user() = 'admin' then c else '***' end");
        assertEquals("p", valid.getName());
    }

    @Test
    void freshDatabasePersistsRlsAndMaskingSystemTables() {
        database = new Database(tempDir.toString());
        database.executeQuery("CREATE TABLE S2259_TBL (ID INTEGER, TENANT_ID STRING, SALARY INTEGER)", null);
        database.executeQuery("CREATE POLICY s2259_filter ON S2259_TBL FOR SELECT "
                + "USING (TENANT_ID = CURRENT_USER)", null);
        database.executeQuery("ALTER TABLE S2259_TBL ENABLE ROW LEVEL SECURITY", null);
        database.executeQuery("CREATE MASKING POLICY s2259_mask ON S2259_TBL COLUMN SALARY "
                + "USING (case when current_user() = 'admin' then SALARY else '***' end)", null);
        assertEquals("Masking policy created: s2259_mask2",
                String.valueOf(database.executeQuery(
                        "CREATE MASKING POLICY s2259_mask2 ON S2259_TBL COLUMN ID "
                                + "USING (case when current_user() = 'admin' then ID else '0' end)", null)));
    }
}
