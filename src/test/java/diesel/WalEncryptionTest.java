package diesel;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import diesel.security.tde.FileMasterKeyProvider;
import diesel.security.tde.RotatingTdeCipher;
import diesel.wal.WALEntry;
import diesel.wal.WALOpcode;
import diesel.wal.WALSegment;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** Prompt4 #125: WAL segments are encrypted with the TDE master key. */
@Tag("storage")
class WalEncryptionTest {

    private static final byte[] SECRET = "WAL_SECRET_SENTINEL_987".getBytes(StandardCharsets.UTF_8);

    @TempDir
    Path tempDir;

    private RotatingTdeCipher cipher;

    @BeforeEach
    void setUp() throws Exception {
        FileMasterKeyProvider provider = FileMasterKeyProvider.create(
                tempDir.resolve("master.key"), "wal-test-passphrase");
        cipher = new RotatingTdeCipher(provider.getMasterKey());
    }

    @Test
    void segmentBytesAreNotReadableButReopenAndDecode() throws Exception {
        WALSegment segment = WALSegment.create(tempDir, 1, cipher);
        segment.append(new WALEntry(1L, 1L, WALOpcode.BEGIN, null, SECRET));
        segment.force();
        segment.close();

        Path file = tempDir.resolve("wal-0001.log");
        byte[] raw = Files.readAllBytes(file);
        assertFalse(TablespaceEncryptionTest.contains(raw, "DWAL".getBytes(StandardCharsets.US_ASCII)));
        assertFalse(TablespaceEncryptionTest.contains(raw, SECRET));
        assertTrue(Files.exists(tempDir.resolve("wal-0001.log.tde")));

        WALSegment reopened = WALSegment.open(tempDir, 1, true, cipher);
        List<WALEntry> entries = reopened.readAll();
        assertEquals(1, entries.size());
        assertArrayEquals(SECRET, entries.get(0).getAfterImage());
        reopened.close();
    }

    @Test
    void plaintextSegmentsRemainByteCompatibleWithoutCipher() throws Exception {
        WALSegment segment = WALSegment.create(tempDir, 2);
        segment.append(new WALEntry(1L, 1L, WALOpcode.BEGIN, null, SECRET));
        segment.force();
        segment.close();

        byte[] raw = Files.readAllBytes(tempDir.resolve("wal-0002.log"));
        assertTrue(TablespaceEncryptionTest.contains(raw, "DWAL".getBytes(StandardCharsets.US_ASCII)));
        assertTrue(TablespaceEncryptionTest.contains(raw, SECRET));
        assertFalse(Files.exists(tempDir.resolve("wal-0002.log.tde")));
    }
}
