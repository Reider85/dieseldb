package diesel;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;

import java.nio.charset.StandardCharsets;
import java.nio.file.Path;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import diesel.security.tde.FileMasterKeyProvider;
import diesel.security.tde.TdeCipher;
import diesel.storage.page.BufferPool;
import diesel.storage.page.Page;
import diesel.storage.page.PageCipher;
import diesel.storage.page.PageId;
import diesel.storage.page.PageManager;
import diesel.storage.page.PinnedPage;

/** Decrypted pages must be cached by the buffer pool (prompt4 #123). */
@Tag("storage")
class BufferPoolCacheTest {

    private static final int PAGE_SIZE = 8192;
    private static final byte[] ROW = "cached row".getBytes(StandardCharsets.UTF_8);
    private static final PageId PAGE_A = new PageId(1, 1, 0);
    private static final PageId PAGE_B = new PageId(1, 1, 1);

    @TempDir
    Path tempDir;

    private Path pageFile;
    private TdeCipher cipher;
    private PageManager manager;

    @BeforeEach
    void setUp() throws Exception {
        pageFile = tempDir.resolve("pages.db");
        FileMasterKeyProvider provider = FileMasterKeyProvider.create(tempDir.resolve("master.key"), "passphrase");
        cipher = new TdeCipher(provider.getMasterKey());
        manager = open(10);
    }

    @AfterEach
    void tearDown() throws Exception {
        if (manager != null) {
            manager.close();
        }
    }

    @Test
    void repeatedReadsComeFromBufferPoolWithoutDecryption() throws Exception {
        write(PAGE_A);
        reopen(10);
        cipher.resetCounts();
        BufferPool pool = manager.getBufferPool();
        long hitsBefore = pool.getHits();

        try (PinnedPage pinned = manager.readPage(PAGE_A)) {
            assertArrayEquals(ROW, pinned.getPage().get(0));
        }
        assertEquals(1, cipher.getDecryptCount(), "first disk read must decrypt once");

        for (int i = 0; i < 9; i++) {
            try (PinnedPage pinned = manager.readPage(PAGE_A)) {
                assertArrayEquals(ROW, pinned.getPage().get(0));
            }
        }
        assertEquals(1, cipher.getDecryptCount(), "cached reads must not decrypt again");
        assertEquals(9, pool.getHits() - hitsBefore, "all nine repeat reads must be buffer-pool hits");
    }

    @Test
    void evictionForcesAnotherDecryption() throws Exception {
        write(PAGE_A);
        write(PAGE_B);
        reopen(1);
        cipher.resetCounts();

        read(PAGE_A);
        assertEquals(1, cipher.getDecryptCount());
        read(PAGE_B);
        assertEquals(2, cipher.getDecryptCount(), "reading B evicts A from the one-page pool");
        read(PAGE_A);
        assertEquals(3, cipher.getDecryptCount(), "A must be decrypted again after eviction");
    }

    private PageManager open(int capacity) throws Exception {
        return PageManager.open(pageFile, capacity, PAGE_SIZE, new PageCipher(pageFile, cipher));
    }

    private void reopen(int capacity) throws Exception {
        manager.close();
        manager = open(capacity);
    }

    private void write(PageId id) throws Exception {
        Page page = new Page(id, PAGE_SIZE);
        page.insert(ROW);
        manager.writePage(page);
        manager.flush();
    }

    private void read(PageId id) throws Exception {
        try (PinnedPage pinned = manager.readPage(id)) {
            assertArrayEquals(ROW, pinned.getPage().get(0));
        }
    }
}
