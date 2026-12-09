package diesel;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import diesel.security.tde.FileMasterKeyProvider;
import diesel.security.tde.TdeCipher;
import diesel.storage.page.Page;
import diesel.storage.page.PageCipher;
import diesel.storage.page.PageId;
import diesel.storage.page.PageManager;
import diesel.storage.page.PinnedPage;

/** At-rest page encryption acceptance tests (prompt4 #123, R3-037). */
@Tag("storage")
class TdeTest {

    private static final int PAGE_SIZE = 8192;
    private static final byte[] SECRET = "TOP_SECRET_SALARY_12345".getBytes(StandardCharsets.UTF_8);
    private static final PageId PAGE_ID = new PageId(1, 1, 0);
    private static final String PASSPHRASE = "correct horse battery staple";

    @TempDir
    Path tempDir;

    private Path pageFile;
    private Path keyFile;
    private TdeCipher cipher;
    private PageCipher pageCipher;
    private PageManager manager;

    @BeforeEach
    void setUp() throws Exception {
        pageFile = tempDir.resolve("pages.db");
        keyFile = tempDir.resolve("master.key");
        FileMasterKeyProvider provider = FileMasterKeyProvider.create(keyFile, PASSPHRASE);
        cipher = new TdeCipher(provider.getMasterKey());
        pageCipher = new PageCipher(pageFile, cipher);
        manager = PageManager.open(pageFile, 10, PAGE_SIZE, pageCipher);
    }

    @AfterEach
    void tearDown() throws Exception {
        if (manager != null) {
            manager.close();
        }
    }

    @Test
    void pageFileContainsNoPlaintextButReopensWithSameKey() throws Exception {
        writeSecret();

        byte[] raw = Files.readAllBytes(pageFile);
        assertFalse(contains(raw, SECRET), "page file must not contain the plaintext tuple");
        assertTrue(Files.exists(pageCipher.getMetadataPath()), "per-page IV/tag sidecar must exist");

        manager.close();
        manager = null;

        FileMasterKeyProvider reopened = FileMasterKeyProvider.open(keyFile, PASSPHRASE);
        PageCipher reopenedCipher = new PageCipher(pageFile, new TdeCipher(reopened.getMasterKey()));
        manager = PageManager.open(pageFile, 10, PAGE_SIZE, reopenedCipher);
        try (PinnedPage pinned = manager.readPage(PAGE_ID)) {
            assertArrayEquals(SECRET, pinned.getPage().get(0));
        }
    }

    @Test
    void wrongPassphraseOrTamperedKeyFileIsRejected() throws Exception {
        assertThrows(IOException.class, () -> FileMasterKeyProvider.open(keyFile, "wrong passphrase"));

        byte[] damaged = Files.readAllBytes(keyFile);
        damaged[damaged.length - 1] ^= 0x01;
        Files.write(keyFile, damaged);
        assertThrows(IOException.class, () -> FileMasterKeyProvider.open(keyFile, PASSPHRASE));
    }

    @Test
    void tamperedCiphertextFailsAuthentication() throws Exception {
        writeSecret();
        manager.close();
        manager = null;

        try (java.nio.channels.FileChannel channel = java.nio.channels.FileChannel.open(pageFile,
                java.nio.file.StandardOpenOption.WRITE)) {
            channel.write(java.nio.ByteBuffer.wrap(new byte[] { 0x7f }), 100L);
        }

        PageCipher reopened = new PageCipher(pageFile, cipher);
        manager = PageManager.open(pageFile, 10, PAGE_SIZE, reopened);
        assertThrows(IOException.class, () -> manager.readPage(PAGE_ID));
    }

    @Test
    void missingSidecarMetadataIsRejected() throws Exception {
        writeSecret();
        manager.close();
        manager = null;

        Files.delete(pageCipher.getMetadataPath());

        PageCipher reopened = new PageCipher(pageFile, cipher);
        manager = PageManager.open(pageFile, 10, PAGE_SIZE, reopened);
        assertThrows(IOException.class, () -> manager.readPage(PAGE_ID));
    }

    @Test
    void wrongMasterKeyCannotDecryptExistingPages() throws Exception {
        writeSecret();
        manager.close();
        manager = null;

        Path otherKeyFile = tempDir.resolve("other.key");
        FileMasterKeyProvider other = FileMasterKeyProvider.create(otherKeyFile, "a different passphrase");
        PageCipher wrongCipher = new PageCipher(pageFile, new TdeCipher(other.getMasterKey()));
        manager = PageManager.open(pageFile, 10, PAGE_SIZE, wrongCipher);
        assertThrows(IOException.class, () -> manager.readPage(PAGE_ID));
    }

    private void writeSecret() throws Exception {
        Page page = new Page(PAGE_ID, PAGE_SIZE);
        page.insert(SECRET);
        manager.writePage(page);
        manager.flush();
    }

    private static boolean contains(byte[] haystack, byte[] needle) {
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
