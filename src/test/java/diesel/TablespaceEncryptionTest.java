package diesel;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import diesel.security.tde.EncryptionPolicy;
import diesel.security.tde.EncryptionPolicyRegistry;
import diesel.storage.page.Page;
import diesel.storage.page.PageId;
import diesel.storage.page.PageManager;
import diesel.storage.page.PinnedPage;
import diesel.storage.tablespace.Tablespace;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** Prompt4 #125: two tablespaces carry different encryption policies. */
@Tag("storage")
class TablespaceEncryptionTest {

    private static final byte[] SECRET = "TABLESPACE_SECRET_SENTINEL".getBytes(StandardCharsets.UTF_8);

    @TempDir
    Path tempDir;

    private Database database;

    @BeforeEach
    void setUp() {
        System.setProperty("tde.enabled", "true");
        System.setProperty("tde.passphrase", "tablespace-test-passphrase");
        System.setProperty("wal.enabled", "false");
        database = new Database(tempDir.toString());
    }

    @AfterEach
    void tearDown() {
        if (database != null) {
            database.close();
        }
        System.clearProperty("tde.enabled");
        System.clearProperty("tde.passphrase");
        System.clearProperty("wal.enabled");
    }

    @Test
    void differentTablespacesCarryDifferentEncryptionPolicies() throws Exception {
        database.executeQuery("CREATE TABLESPACE enc ENCRYPTION = 'AES-256-GCM'", null);
        database.executeQuery("CREATE TABLESPACE plain ENCRYPTION = 'NONE'", null);

        EncryptionPolicyRegistry registry = database.getTablespaceRegistry().policyRegistry();
        assertEquals(EncryptionPolicy.ALGORITHM_AES_GCM, registry.get("enc").algorithm());
        assertTrue(registry.get("enc").enabled());
        assertEquals(EncryptionPolicy.ALGORITHM_NONE, registry.get("plain").algorithm());
        assertFalse(registry.get("plain").enabled());

        writeSentinel("enc");
        writeSentinel("plain");

        Path encryptedFile = database.getTablespaceRegistry().getTablespace("enc")
                .getDirectoryPath().resolve("file-001.dat");
        Path plainFile = database.getTablespaceRegistry().getTablespace("plain")
                .getDirectoryPath().resolve("file-001.dat");
        assertFalse(contains(Files.readAllBytes(encryptedFile), SECRET));
        assertTrue(Files.exists(encryptedFile.resolveSibling("file-001.dat.tde")));
        assertTrue(contains(Files.readAllBytes(plainFile), SECRET));
    }

    @Test
    void pagesAreRoutedToTheirOwnTablespaceFiles() throws Exception {
        database.executeQuery("CREATE TABLESPACE enc ENCRYPTION = 'AES-256-GCM'", null);
        Tablespace tablespace = database.getTablespaceRegistry().getTablespace("enc");
        PageManager manager = database.getPageManager();

        PageId id = manager.allocatePage(tablespace.getId());
        Page page = new Page(id, manager.pageSize());
        int slot = page.insert(SECRET);
        manager.writePage(page);
        manager.flush();

        Path pageFile = tablespace.getPageFile();
        assertTrue(Files.exists(pageFile));
        assertFalse(contains(Files.readAllBytes(pageFile), SECRET));
        assertTrue(Files.exists(pageFile.resolveSibling("pages.db.tde")));
        assertFalse(contains(Files.readAllBytes(Path.of(tempDir.toString(), "pages.db")), SECRET));

        try (PinnedPage pinned = manager.readPage(id)) {
            assertArrayEquals(SECRET, pinned.getPage().get(slot));
        }
    }

    private void writeSentinel(String name) throws Exception {
        Tablespace tablespace = database.getTablespaceRegistry().getTablespace(name);
        ByteBuffer buffer = ByteBuffer.allocate(8192);
        buffer.put(SECRET);
        buffer.flip();
        tablespace.writePage(0, buffer);
        tablespace.flush();
    }

    static boolean contains(byte[] haystack, byte[] needle) {
        outer:
        for (int i = 0; i <= haystack.length - needle.length; i++) {
            for (int j = 0; j < needle.length; j++) {
                if (haystack[i + j] != needle[j]) {
                    continue outer;
                }
            }
            return true;
        }
        return false;
    }
}
