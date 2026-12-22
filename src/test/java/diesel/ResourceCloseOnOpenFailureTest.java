package diesel;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import diesel.security.tde.RotationJournal;
import diesel.wal.WALFormatException;
import diesel.wal.WALSegment;

/**
 * Regression proof for SonarQube java:S2095: failed factory opens must release
 * their FileChannel before propagating the error (on Windows an open channel
 * prevents deleting the file).
 */
@Tag("storage")
class ResourceCloseOnOpenFailureTest {

    @TempDir
    Path tempDir;

    @Test
    void rotationJournalClosesChannelWhenHeaderIsInvalid() throws IOException {
        Path journal = tempDir.resolve("rotation.journal");
        Files.write(journal, "BAD!-garbage".getBytes(StandardCharsets.US_ASCII));

        assertThrows(IOException.class, () -> RotationJournal.open(journal));
        assertTrue(Files.deleteIfExists(journal));
        assertFalse(Files.exists(journal));
    }

    @Test
    void walSegmentClosesChannelWhenHeaderIsCorrupt() throws IOException {
        Files.write(tempDir.resolve("wal-0001.log"),
                "BAD!........................".getBytes(StandardCharsets.US_ASCII));

        assertThrows(WALFormatException.class, () -> WALSegment.open(tempDir, 1, false));
        assertTrue(Files.deleteIfExists(tempDir.resolve("wal-0001.log")));
        assertFalse(Files.exists(tempDir.resolve("wal-0001.log")));
    }
}
