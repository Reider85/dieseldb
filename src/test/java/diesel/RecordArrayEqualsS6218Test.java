package diesel;

import diesel.net.MessageType;
import diesel.net.WireProtocol;
import diesel.replication.ReplicationWire;
import diesel.storage.avro.AvroSyncMarkerManager;
import diesel.wal.WALOpcode;
import diesel.wal.WALWriteRequest;
import java.io.File;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * SonarQube java:S6218 regression: records with array fields must consider
 * array content (not reference identity) in equals, hashCode and toString.
 */
@Tag("smoke")
class RecordArrayEqualsS6218Test {

    @Test
    void wireFrameComparesPayloadContent() {
        WireProtocol.Frame first = new WireProtocol.Frame(
                MessageType.QUERY, new byte[] {1, 2, 3}, false);
        WireProtocol.Frame sameContent = new WireProtocol.Frame(
                MessageType.QUERY, new byte[] {1, 2, 3}, false);
        WireProtocol.Frame differentContent = new WireProtocol.Frame(
                MessageType.QUERY, new byte[] {1, 2, 4}, false);

        assertEquals(first, sameContent);
        assertEquals(first.hashCode(), sameContent.hashCode());
        assertNotEquals(first, differentContent);
        assertNotEquals(first, new WireProtocol.Frame(MessageType.QUERY, new byte[] {1, 2, 3}, true));
        assertTrue(first.toString().contains("payload=[1, 2, 3]"));
        assertFalse(first.toString().contains("[B@"));
    }

    @Test
    void replicationFrameAndBackupFileCompareContent() {
        ReplicationWire.Frame frame = new ReplicationWire.Frame(7, new byte[] {10, 20});
        ReplicationWire.Frame sameFrame = new ReplicationWire.Frame(7, new byte[] {10, 20});
        assertEquals(frame, sameFrame);
        assertEquals(frame.hashCode(), sameFrame.hashCode());
        assertNotEquals(frame, new ReplicationWire.Frame(7, new byte[] {10, 21}));
        assertTrue(frame.toString().contains("payload=[10, 20]"));

        ReplicationWire.BackupFile file = new ReplicationWire.BackupFile("a.txt", new byte[] {5, 6});
        ReplicationWire.BackupFile sameFile = new ReplicationWire.BackupFile("a.txt", new byte[] {5, 6});
        assertEquals(file, sameFile);
        assertEquals(file.hashCode(), sameFile.hashCode());
        assertNotEquals(file, new ReplicationWire.BackupFile("a.txt", new byte[] {5, 7}));
        assertNotEquals(file, new ReplicationWire.BackupFile("b.txt", new byte[] {5, 6}));
        assertTrue(file.toString().contains("content=[5, 6]"));
    }

    @Test
    void avroSyncMarkerRecordsCompareMarkerContent() {
        AvroSyncMarkerManager.SyncMarkerInfo first =
                new AvroSyncMarkerManager.SyncMarkerInfo(new byte[] {9, 8}, 100L, 3);
        AvroSyncMarkerManager.SyncMarkerInfo same =
                new AvroSyncMarkerManager.SyncMarkerInfo(new byte[] {9, 8}, 100L, 3);
        assertEquals(first, same);
        assertEquals(first.hashCode(), same.hashCode());
        assertNotEquals(first,
                new AvroSyncMarkerManager.SyncMarkerInfo(new byte[] {9, 7}, 100L, 3));
        assertTrue(first.toString().contains("marker=[9, 8]"));

        File path = new File("dummy.avro");
        AvroSyncMarkerManager.RecoveryResult result = new AvroSyncMarkerManager.RecoveryResult(
                path, true, 2, 42L, new byte[] {1, 2}, 256L, false, List.of("note"));
        AvroSyncMarkerManager.RecoveryResult sameResult = new AvroSyncMarkerManager.RecoveryResult(
                path, true, 2, 42L, new byte[] {1, 2}, 256L, false, List.of("note"));
        assertEquals(result, sameResult);
        assertEquals(result.hashCode(), sameResult.hashCode());
        assertNotEquals(result, new AvroSyncMarkerManager.RecoveryResult(
                path, true, 2, 42L, new byte[] {1, 3}, 256L, false, List.of("note")));
        assertTrue(result.toString().contains("lastValidMarker=[1, 2]"));
    }

    @Test
    void walWriteRequestComparesBeforeAfterContent() {
        CompletableFuture<diesel.wal.WALEntry> future = new CompletableFuture<>();
        WALWriteRequest first = new WALWriteRequest(11L, WALOpcode.INSERT,
                new byte[] {1}, new byte[] {2, 3}, future, 99L);
        WALWriteRequest same = new WALWriteRequest(11L, WALOpcode.INSERT,
                new byte[] {1}, new byte[] {2, 3}, future, 99L);
        assertEquals(first, same);
        assertEquals(first.hashCode(), same.hashCode());
        assertNotEquals(first, new WALWriteRequest(11L, WALOpcode.INSERT,
                new byte[] {1}, new byte[] {2, 4}, future, 99L));
        assertTrue(first.toString().contains("before=[1]"));
        assertTrue(first.toString().contains("after=[2, 3]"));

        CompletableFuture<Void> barrierFuture = new CompletableFuture<>();
        assertEquals(WALWriteRequest.createFlushBarrier(barrierFuture),
                WALWriteRequest.createFlushBarrier(barrierFuture));
    }
}
