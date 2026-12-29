package diesel.security.tde;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.security.GeneralSecurityException;
import java.util.Arrays;

/** Chunked AES-GCM encryption for WAL segments with an external IV/tag sidecar (prompt4 #125). */
public final class WalCipher implements AutoCloseable {

    public static final int CHUNK_SIZE = 4096;
    public static final int METADATA_LENGTH = TdeCipher.IV_LENGTH + TdeCipher.TAG_LENGTH + 4;

    private final FileChannel channel;
    private final RotatingTdeCipher cipher;
    private final Path metadataPath;
    private final FileChannel metadata;
    private volatile boolean closed;

    public WalCipher(FileChannel channel, Path segmentFile, RotatingTdeCipher cipher) throws IOException {
        if (channel == null || segmentFile == null || cipher == null) {
            throw new IllegalArgumentException("channel, segmentFile and cipher must not be null");
        }
        this.channel = channel;
        this.cipher = cipher;
        this.metadataPath = segmentFile.resolveSibling(segmentFile.getFileName().toString() + ".tde");
        this.metadata = FileChannel.open(metadataPath,
                StandardOpenOption.READ, StandardOpenOption.WRITE, StandardOpenOption.CREATE);
    }

    public byte[] read(long offset, int length) throws IOException {
        ensureOpen();
        if (length < 0) {
            throw new IllegalArgumentException("negative read length");
        }
        byte[] result = new byte[length];
        if (length == 0) {
            return result;
        }
        long end = offset + length;
        for (long chunk = offset / CHUNK_SIZE; chunk <= (end - 1) / CHUNK_SIZE; chunk++) {
            byte[] plain = readChunk(chunk);
            if (plain.length == 0) {
                continue;
            }
            long chunkStart = chunk * (long) CHUNK_SIZE;
            int from = (int) Math.max(0, offset - chunkStart);
            int to = (int) Math.min(plain.length, end - chunkStart);
            if (from < to) {
                System.arraycopy(plain, from, result, (int) (chunkStart + from - offset), to - from);
            }
        }
        return result;
    }

    public void write(long offset, byte[] data) throws IOException {
        ensureOpen();
        if (data == null || data.length == 0) {
            return;
        }
        long end = offset + data.length;
        for (long chunk = offset / CHUNK_SIZE; chunk <= (end - 1) / CHUNK_SIZE; chunk++) {
            long chunkStart = chunk * (long) CHUNK_SIZE;
            byte[] oldPlain = readChunk(chunk);
            int oldLength = oldPlain.length;
            int newLength = (int) Math.clamp(end - chunkStart, Math.min(oldLength, CHUNK_SIZE), CHUNK_SIZE);
            byte[] plain = new byte[newLength];
            System.arraycopy(oldPlain, 0, plain, 0, oldLength);
            int from = (int) Math.max(0, offset - chunkStart);
            int to = (int) Math.min(newLength, end - chunkStart);
            System.arraycopy(data, (int) (chunkStart + from - offset), plain, from, to - from);

            byte[] iv = cipher.newIv();
            byte[] sealedChunk;
            try {
                sealedChunk = cipher.encrypt(plain, iv);
            } catch (GeneralSecurityException e) {
                throw new IOException("AES-GCM encryption failed for WAL chunk " + chunk, e);
            }
            if (sealedChunk.length != newLength + TdeCipher.TAG_LENGTH) {
                throw new IOException("Unexpected encrypted WAL chunk length: " + sealedChunk.length);
            }
            writeFully(channel, Arrays.copyOf(sealedChunk, newLength), chunkStart);

            byte[] metadataRecord = new byte[METADATA_LENGTH];
            System.arraycopy(iv, 0, metadataRecord, 0, TdeCipher.IV_LENGTH);
            System.arraycopy(sealedChunk, newLength, metadataRecord, TdeCipher.IV_LENGTH, TdeCipher.TAG_LENGTH);
            ByteBuffer.wrap(metadataRecord, TdeCipher.IV_LENGTH + TdeCipher.TAG_LENGTH, 4).putInt(newLength);
            writeMetadata(chunk, metadataRecord);
        }
    }

    public void force() throws IOException {
        ensureOpen();
        metadata.force(true);
    }

    public Path getMetadataPath() {
        return metadataPath;
    }

    public RotatingTdeCipher getCipher() {
        return cipher;
    }

    private byte[] readChunk(long chunk) throws IOException {
        byte[] metadataRecord = readMetadata(chunk);
        if (metadataRecord.length == 0) {
            return new byte[0];
        }
        int length = ByteBuffer.wrap(metadataRecord, TdeCipher.IV_LENGTH + TdeCipher.TAG_LENGTH, 4).getInt();
        if (length <= 0 || length > CHUNK_SIZE) {
            return new byte[0];
        }
        long chunkStart = chunk * (long) CHUNK_SIZE;
        if (chunkStart + length > channel.size()) {
            return new byte[0];
        }
        byte[] body = new byte[length];
        readFully(channel, body, chunkStart);
        byte[] iv = Arrays.copyOfRange(metadataRecord, 0, TdeCipher.IV_LENGTH);
        byte[] tag = Arrays.copyOfRange(metadataRecord, TdeCipher.IV_LENGTH, TdeCipher.IV_LENGTH + TdeCipher.TAG_LENGTH);
        byte[] sealedChunk = new byte[length + TdeCipher.TAG_LENGTH];
        System.arraycopy(body, 0, sealedChunk, 0, length);
        System.arraycopy(tag, 0, sealedChunk, length, TdeCipher.TAG_LENGTH);
        try {
            return cipher.decrypt(sealedChunk, iv);
        } catch (GeneralSecurityException e) {
            return new byte[0];
        }
    }

    private byte[] readMetadata(long chunk) throws IOException {
        long offset = chunk * (long) METADATA_LENGTH;
        ByteBuffer buffer = ByteBuffer.allocate(METADATA_LENGTH);
        int total = 0;
        while (buffer.hasRemaining()) {
            int n = metadata.read(buffer, offset + total);
            if (n < 0) {
                break;
            }
            total += n;
        }
        if (total != METADATA_LENGTH) {
            return new byte[0];
        }
        byte[] metadataRecord = buffer.array();
        for (byte b : metadataRecord) {
            if (b != 0) {
                return metadataRecord;
            }
        }
        return new byte[0];
    }

    private void writeMetadata(long chunk, byte[] metadataRecord) throws IOException {
        long offset = chunk * (long) METADATA_LENGTH;
        ByteBuffer buffer = ByteBuffer.wrap(metadataRecord);
        int total = 0;
        while (buffer.hasRemaining()) {
            int n = metadata.write(buffer, offset + total);
            if (n <= 0) {
                throw new IOException("Failed to write WAL TDE metadata at " + offset);
            }
            total += n;
        }
        metadata.force(true);
    }

    private static void readFully(FileChannel channel, byte[] target, long offset) throws IOException {
        ByteBuffer buffer = ByteBuffer.wrap(target);
        int total = 0;
        while (buffer.hasRemaining()) {
            int n = channel.read(buffer, offset + total);
            if (n < 0) {
                throw new IOException("Truncated WAL segment at offset " + (offset + total));
            }
            total += n;
        }
    }

    private static void writeFully(FileChannel channel, byte[] source, long offset) throws IOException {
        ByteBuffer buffer = ByteBuffer.wrap(source);
        int total = 0;
        while (buffer.hasRemaining()) {
            int n = channel.write(buffer, offset + total);
            if (n <= 0) {
                throw new IOException("Failed to write WAL segment at offset " + (offset + total));
            }
            total += n;
        }
    }

    private void ensureOpen() {
        if (closed) {
            throw new IllegalStateException("WalCipher is closed");
        }
    }

    @Override
    public void close() throws IOException {
        if (!closed) {
            closed = true;
            metadata.close();
        }
    }
}
