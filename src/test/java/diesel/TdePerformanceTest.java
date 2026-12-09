package diesel;

import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;

import diesel.security.tde.FileMasterKeyProvider;
import diesel.security.tde.TdeCipher;
import diesel.storage.page.Page;
import diesel.storage.page.PageCipher;
import diesel.storage.page.PageId;
import diesel.storage.page.PageManager;
import diesel.storage.page.PinnedPage;

/** Read-heavy overhead and AES-NI throughput checks for TDE (prompt4 #123). */
@Tag("perf")
@Isolated
class TdePerformanceTest {

    private static final int PAGE_SIZE = 8192;
    private static final int PAGE_COUNT = 32;
    private static final int READS = 2000;

    @TempDir
    Path tempDir;

    private TdeCipher cipher;
    private PageManager plain;
    private PageManager encrypted;
    private List<PageId> ids;

    @BeforeEach
    void setUp() throws Exception {
        java.nio.file.Path plainFile = tempDir.resolve("plain.pages");
        java.nio.file.Path encryptedFile = tempDir.resolve("encrypted.pages");
        FileMasterKeyProvider provider = FileMasterKeyProvider.create(tempDir.resolve("master.key"), "passphrase");
        cipher = new TdeCipher(provider.getMasterKey());

        plain = PageManager.open(plainFile, PAGE_COUNT + 1, PAGE_SIZE);
        encrypted = PageManager.open(encryptedFile, PAGE_COUNT + 1, PAGE_SIZE,
                new PageCipher(encryptedFile, cipher));

        ids = new ArrayList<>();
        byte[] row = "read-heavy workload row".getBytes(StandardCharsets.UTF_8);
        for (int i = 0; i < PAGE_COUNT; i++) {
            PageId id = new PageId(1, 1, i);
            ids.add(id);
            Page page = new Page(id, PAGE_SIZE);
            page.insert(row);
            plain.writePage(page);
            encrypted.writePage(page);
        }
        plain.flush();
        encrypted.flush();
        readAll(plain);
        readAll(encrypted);
    }

    @AfterEach
    void tearDown() throws Exception {
        if (plain != null) {
            plain.close();
        }
        if (encrypted != null) {
            encrypted.close();
        }
    }

    @Test
    void cachedReadHeavyWorkloadOverheadIsBelowFivePercent() {
        for (int i = 0; i < 3; i++) {
            readAll(plain);
            readAll(encrypted);
        }
        double[] ratios = new double[5];
        for (int i = 0; i < ratios.length; i++) {
            long plainTime;
            long encryptedTime;
            if (i % 2 == 0) {
                plainTime = timed(plain);
                encryptedTime = timed(encrypted);
            } else {
                encryptedTime = timed(encrypted);
                plainTime = timed(plain);
            }
            ratios[i] = (double) encryptedTime / plainTime;
        }
        java.util.Arrays.sort(ratios);
        double median = ratios[ratios.length / 2];
        assertTrue(median < 1.05, String.format(
                "TDE read-heavy overhead %.2f%% exceeds 5%% (median ratio encrypted/plain)",
                (median - 1.0) * 100));
    }

    private long timed(PageManager manager) {
        long start = System.nanoTime();
        readAll(manager);
        return System.nanoTime() - start;
    }

    @Test
    void singlePageDecryptUsesFastAesPath() throws Exception {
        byte[] iv = cipher.newIv();
        byte[] sealed = cipher.encrypt(new byte[PAGE_SIZE], iv);
        for (int i = 0; i < 200; i++) {
            cipher.decrypt(sealed, iv);
        }
        long start = System.nanoTime();
        int iterations = 2000;
        for (int i = 0; i < iterations; i++) {
            cipher.decrypt(sealed, iv);
        }
        long microsPerPage = (System.nanoTime() - start) / iterations / 1000;
        assertTrue(microsPerPage < 1000, "8KB page decrypt took " + microsPerPage + " µs (expected < 1000 µs)");
    }

    private void readAll(PageManager manager) {
        for (int i = 0; i < READS; i++) {
            for (PageId id : ids) {
                try (PinnedPage pinned = manager.readPage(id)) {
                    if (pinned.getPage() == null) {
                        throw new IllegalStateException("missing page " + id);
                    }
                } catch (Exception e) {
                    throw new IllegalStateException("read failed for " + id, e);
                }
            }
        }
    }
}
