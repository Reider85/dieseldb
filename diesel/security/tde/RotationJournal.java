package diesel.security.tde;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

/**
 * Append-only undo journal for page re-encryption (prompt4 #124). Before a
 * page is rewritten, its old ciphertext and IV/tag record are appended and
 * forced to disk. After a crash, {@link KeyRotationManager} restores the
 * recorded pages before retrying the rotation, so a torn write cannot make a
 * page unreadable.
 */
public final class RotationJournal implements AutoCloseable {

    private static final byte[] MAGIC = "DKR1".getBytes(StandardCharsets.US_ASCII);

    /** One journal entry: a page number, its original ciphertext and metadata. */
    public static final class Entry {
        private final long pageNum;
        private final byte[] ciphertext;
        private final byte[] metadata;

        private Entry(long pageNum, byte[] ciphertext, byte[] metadata) {
            this.pageNum = pageNum;
            this.ciphertext = ciphertext;
            this.metadata = metadata;
        }

        public long getPageNum() {
            return pageNum;
        }

        public byte[] getCiphertext() {
            return ciphertext.clone();
        }

        public byte[] getMetadata() {
            return metadata.clone();
        }
    }

    private final Path path;
    private final FileChannel channel;
    private final List<Entry> entries = new ArrayList<>();

    private RotationJournal(Path path, FileChannel channel) {
        this.path = path;
        this.channel = channel;
    }

    public static RotationJournal open(Path path) throws IOException {
        RotationJournal journal = new RotationJournal(path,
                FileChannel.open(path, StandardOpenOption.READ, StandardOpenOption.WRITE,
                        StandardOpenOption.CREATE));
        try {
            journal.readExisting();
        } catch (IOException | RuntimeException | Error e) {
            try {
                journal.close();
            } catch (IOException closeEx) {
                e.addSuppressed(closeEx);
            }
            throw e;
        }
        return journal;
    }

    public void recordRotation(long pageNum, byte[] ciphertext, byte[] metadata) throws IOException {
        if (channel.size() == 0) {
            writeFully(ByteBuffer.wrap(MAGIC), 0);
        }
        ByteBuffer out = ByteBuffer.allocate(8 + 4 + ciphertext.length + 4 + metadata.length)
                .order(ByteOrder.BIG_ENDIAN);
        out.putLong(pageNum).putInt(ciphertext.length).put(ciphertext)
                .putInt(metadata.length).put(metadata).flip();
        writeFully(out, channel.size());
        channel.force(true);
        entries.add(new Entry(pageNum, ciphertext.clone(), metadata.clone()));
    }

    public List<Entry> getEntries() {
        return Collections.unmodifiableList(entries);
    }

    public boolean hasEntries() {
        return !entries.isEmpty();
    }

    /** Clears the journal after a successful rotation. */
    public void complete() throws IOException {
        channel.truncate(0);
        channel.force(true);
        channel.close();
        Files.deleteIfExists(path);
    }

    @Override
    public void close() throws IOException {
        if (channel.isOpen()) {
            channel.close();
        }
    }

    private void readExisting() throws IOException {
        long size = channel.size();
        if (size == 0) {
            return;
        }
        ByteBuffer header = ByteBuffer.allocate(MAGIC.length);
        readFully(header, 0);
        if (!Arrays.equals(header.array(), MAGIC)) {
            throw new IOException("Invalid rotation journal magic: " + path);
        }
        long offset = MAGIC.length;
        ByteBuffer lengthBuffer = ByteBuffer.allocate(8).order(ByteOrder.BIG_ENDIAN);
        while (offset + 8 <= size) {
            lengthBuffer.clear();
            readFully(lengthBuffer, offset);
            long pageNum = lengthBuffer.getLong(0);
            offset += 8;
            int cipherLen = readInt(offset);
            offset += 4;
            if (cipherLen < 0 || cipherLen > 1024 * 1024 || offset + (long) cipherLen + 4 > size) {
                throw new IOException("Corrupt rotation journal entry at offset " + offset);
            }
            byte[] ciphertext = new byte[cipherLen];
            readFully(ByteBuffer.wrap(ciphertext), offset);
            offset += cipherLen;
            int metaLen = readInt(offset);
            offset += 4;
            if (metaLen < 0 || metaLen > 1024 || offset + metaLen > size) {
                throw new IOException("Corrupt rotation journal metadata at offset " + offset);
            }
            byte[] metadata = new byte[metaLen];
            readFully(ByteBuffer.wrap(metadata), offset);
            offset += metaLen;
            entries.add(new Entry(pageNum, ciphertext, metadata));
        }
    }

    private int readInt(long offset) throws IOException {
        ByteBuffer buffer = ByteBuffer.allocate(4).order(ByteOrder.BIG_ENDIAN);
        readFully(buffer, offset);
        return buffer.getInt(0);
    }

    private void readFully(ByteBuffer buffer, long offset) throws IOException {
        int total = 0;
        while (buffer.hasRemaining()) {
            int read = channel.read(buffer, offset + total);
            if (read < 0) {
                throw new IOException("Truncated rotation journal: " + path);
            }
            total += read;
        }
    }

    private void writeFully(ByteBuffer buffer, long offset) throws IOException {
        int total = 0;
        while (buffer.hasRemaining()) {
            int written = channel.write(buffer, offset + total);
            if (written <= 0) {
                throw new IOException("Failed to write rotation journal");
            }
            total += written;
        }
    }
}
