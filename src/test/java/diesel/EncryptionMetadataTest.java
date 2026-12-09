package diesel;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import diesel.security.tde.EncryptionPolicy;
import diesel.security.tde.EncryptionPolicyRegistry;
import java.nio.file.Path;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.io.TempDir;

/** Prompt4 #125: encryption metadata survives a database restart. */
@Tag("storage")
class EncryptionMetadataTest {

    @TempDir
    Path tempDir;

    private Database database;

    @AfterEach
    void tearDown() {
        if (database != null) {
            database.close();
            database = null;
        }
        System.clearProperty("tde.enabled");
        System.clearProperty("tde.passphrase");
        System.clearProperty("wal.enabled");
        System.clearProperty("tablespace.default.encryption");
    }

    @Test
    void policiesAndKeysAreRestoredAfterRestart() {
        System.setProperty("tde.enabled", "true");
        System.setProperty("tde.passphrase", "metadata-test-passphrase");
        System.setProperty("wal.enabled", "false");
        database = new Database(tempDir.toString());

        database.executeQuery("CREATE TABLESPACE secure LOCATION = '"
                + tempDir.resolve("ts_secure") + "' ENCRYPTION = 'AES-256-GCM'", null);
        database.executeQuery("CREATE TABLESPACE open ENCRYPTION = 'NONE'", null);
        assertEquals(3, database.getTablespaceRegistry().policyRegistry().all().size());
        database.close();
        database = null;

        database = new Database(tempDir.toString());
        EncryptionPolicyRegistry registry = database.getTablespaceRegistry().policyRegistry();
        EncryptionPolicy secure = registry.get("secure");
        assertNotNull(secure);
        assertEquals(EncryptionPolicy.ALGORITHM_AES_GCM, secure.algorithm());
        assertTrue(secure.enabled());
        assertEquals(tempDir.resolve("ts_secure").toString(), secure.directoryPath());
        assertNotNull(database.getTablespaceRegistry().getTablespace("secure").getCipher());

        EncryptionPolicy open = registry.get("open");
        assertNotNull(open);
        assertEquals(EncryptionPolicy.ALGORITHM_NONE, open.algorithm());
        assertFalse(open.enabled());
        assertNull(database.getTablespaceRegistry().getTablespace("open").getCipher());
    }

    @Test
    void defaultEncryptionConfigIsAppliedToNewTablespaces() {
        System.setProperty("tde.enabled", "true");
        System.setProperty("tde.passphrase", "metadata-test-passphrase");
        System.setProperty("wal.enabled", "false");
        System.setProperty("tablespace.default.encryption", "true");
        database = new Database(tempDir.toString());

        database.executeQuery("CREATE TABLESPACE implicit", null);
        EncryptionPolicy policy = database.getTablespaceRegistry().policyRegistry().get("implicit");
        assertNotNull(policy);
        assertEquals(EncryptionPolicy.ALGORITHM_AES_GCM, policy.algorithm());
        assertTrue(policy.enabled());
    }
}
