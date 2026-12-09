package diesel.storage.page;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.security.GeneralSecurityException;
import java.util.Arrays;

import diesel.security.tde.TdeCipher;

/**
 * Transparent page cipher wrapper: encrypts a serialized page on its way to
 * disk and decrypts it on the way back (prompt4 #123, R3-037).
 *
 * <p>The page file keeps its exact format and size — a page occupies
 * {@code pageNum * pageSize} bytes as before. The per-page 12-byte IV and
 * 16-byte GCM tag are kept in a sidecar file {@code <pageFile>.tde} at offset
 * {@code pageNum * 28}, because the 64-byte v1 page header has no room for
 * them and changing it would invalidate existing page files and WAL images.
 * The page bytes on disk are ciphertext only; plaintext pages (and therefore
 * decrypted bytes) live exclusively in the {@link BufferPool}.
 */
public final class PageCipher implements AutoCloseable {

    /** Size of one sidecar record: 12-byte IV followed by 16-byte GCM tag. */
    public static final int METADATA_LENGTH = TdeCipher.IV_LENGTH + TdeCipher.TAG_LENGTH;

    private final TdeCipher cipher;
    private final Path metadataPath;
    private final FileChannel metadata;
    private volatile boolean closed;

    public PageCipher(Path pageFile, TdeCipher cipher) throws IOException {
        if (pageFile == null || cipher == null) {
            throw new IllegalArgumentException("pageFile and cipher must not be null");
        }
        this.cipher = cipher;
        this.metadataPath = pageFile.resolveSibling(pageFile.getFileName().toString() + ".tde");
        this.metadata = FileChannel.open(metadataPath,
                StandardOpenOption.READ, StandardOpenOption.WRITE, StandardOpenOption.CREATE);
    }

    /**
     * Encrypts one plaintext page; the returned buffer has exactly one page of
     * ciphertext and the authentication metadata is durably written to the sidecar.
     */
    public ByteBuffer encrypt(PageId pageId, ByteBuffer plaintext) throws IOException {
        ensureOpen();
        int pageSize = plaintext.remaining();
        byte[] plain = new byte[pageSize];
        plaintext.duplicate().get(plain);

        byte[] iv = cipher.newIv();
        byte[] sealed;
        try {
            sealed = cipher.encrypt(plain, iv);
        } catch (GeneralSecurityException e) {
            throw new IOException("AES-GCM encryption failed for page " + pageId, e);
        }
        if (sealed.length != pageSize + TdeCipher.TAG_LENGTH) {
            throw new IOException("Unexpected encrypted page length: " + sealed.length);
        }

        byte[] record = new byte[METADATA_LENGTH];
        System.arraycopy(iv, 0, record, 0, TdeCipher.IV_LENGTH);
        System.arraycopy(sealed, pageSize, record, TdeCipher.IV_LENGTH, TdeCipher.TAG_LENGTH);
        writeMetadata(pageId, record);

        return ByteBuffer.wrap(sealed, 0, pageSize);
    }

    /**
     * Decrypts one page read from disk. Missing or tampered metadata and a bad
     * GCM tag are surfaced as I/O errors so the caller's existing checksum/WAL
     * recovery path can react.
     */
    public ByteBuffer decrypt(PageId pageId, ByteBuffer ciphertext) throws IOException {
        ensureOpen();
        int pageSize = ciphertext.remaining();
        byte[] record = readMetadata(pageId);
        byte[] iv = Arrays.copyOfRange(record, 0, TdeCipher.IV_LENGTH);
        byte[] tag = Arrays.copyOfRange(record, TdeCipher.IV_LENGTH, METADATA_LENGTH);

        byte[] sealed = new byte[pageSize + TdeCipher.TAG_LENGTH];
        ciphertext.duplicate().get(sealed, 0, pageSize);
        System.arraycopy(tag, 0, sealed, pageSize, TdeCipher.TAG_LENGTH);

        byte[] plain;
        try {
            plain = cipher.decrypt(sealed, iv);
        } catch (GeneralSecurityException e) {
            throw new IOException("AES-GCM authentication failed for page " + pageId
                    + " (wrong master key or corrupted page)", e);
        }
        if (plain.length != pageSize) {
            throw new IOException("Unexpected decrypted page length: " + plain.length);
        }
        return ByteBuffer.wrap(plain);
    }

    /** Number of page encryptions performed by the underlying cipher. */
    public long getEncryptCount() {
        return cipher.getEncryptCount();
    }

    /** Number of page decryptions performed by the underlying cipher. */
    public long getDecryptCount() {
        return cipher.getDecryptCount();
    }

    /** Path of the sidecar file, exposed for diagnostics and tests. */
    public Path getMetadataPath() {
        return metadataPath;
    }

    private void writeMetadata(PageId pageId, byte[] record) throws IOException {
        long offset = pageId.pageNum() * (long) METADATA_LENGTH;
        writeFully(offset, record);
        metadata.force(true);
    }

    private byte[] readMetadata(PageId pageId) throws IOException {
        long offset = pageId.pageNum() * (long) METADATA_LENGTH;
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
            throw new IOException("Missing TDE metadata for page " + pageId + " in " + metadataPath);
        }
        byte[] record = buffer.array();
        for (byte b : record) {
            if (b != 0) {
                return record;
            }
        }
        throw new IOException("Empty TDE metadata for page " + pageId + " in " + metadataPath);
    }

    private void writeFully(long offset, byte[] record) throws IOException {
        ByteBuffer buffer = ByteBuffer.wrap(record);
        int total = 0;
        while (buffer.hasRemaining()) {
            int n = metadata.write(buffer, offset + total);
            if (n <= 0) {
                throw new IOException("Failed to write TDE metadata at offset " + offset);
            }
            total += n;
        }
    }

    private void ensureOpen() {
        if (closed) {
            throw new IllegalStateException("PageCipher is closed");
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
