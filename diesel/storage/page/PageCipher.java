package diesel.storage.page;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.security.GeneralSecurityException;
import java.util.Arrays;
import java.util.concurrent.locks.ReentrantReadWriteLock;

import diesel.security.tde.RotatingTdeCipher;
import diesel.security.tde.TdeCipher;

/**
 * Transparent page cipher wrapper: encrypts a serialized page on its way to
 * disk and decrypts it on the way back (prompt4 #123).
 *
 * <p>The page file keeps its exact format and size — a page occupies
 * {@code pageNum * pageSize} bytes as before. The per-page 12-byte IV and
 * 16-byte GCM tag are kept in a sidecar file {@code <pageFile>.tde} at offset
 * {@code pageNum * 28}, because the 64-byte v1 page header has no room for
 * them and changing it would invalidate existing page files and WAL images.
 * The page bytes on disk are ciphertext only; plaintext pages (and therefore
 * decrypted bytes) live exclusively in the {@link BufferPool}.
 *
 * <p>Since prompt4 #124 the cipher can rotate its master key. Each page has a
 * striped read/write lock: normal reads and writes hold a read lock for a few
 * microseconds, while {@link #reencrypt} holds the write lock for one page only,
 * so background rotation never blocks writers for a measurable time.
 */
public final class PageCipher implements AutoCloseable {

    /** Size of one sidecar record: 12-byte IV followed by 16-byte GCM tag. */
    public static final int METADATA_LENGTH = TdeCipher.IV_LENGTH + TdeCipher.TAG_LENGTH;

    private static final int LOCK_STRIPES = 256;

    private final RotatingTdeCipher cipher;
    private final Path metadataPath;
    private final FileChannel metadata;
    private final ReentrantReadWriteLock[] locks = new ReentrantReadWriteLock[LOCK_STRIPES];
    private volatile boolean closed;

    public PageCipher(Path pageFile, TdeCipher cipher) throws IOException {
        this(pageFile, new RotatingTdeCipher(cipher, null));
    }

    public PageCipher(Path pageFile, RotatingTdeCipher cipher) throws IOException {
        if (pageFile == null || cipher == null) {
            throw new IllegalArgumentException("pageFile and cipher must not be null");
        }
        this.cipher = cipher;
        this.metadataPath = pageFile.resolveSibling(pageFile.getFileName().toString() + ".tde");
        this.metadata = FileChannel.open(metadataPath,
                StandardOpenOption.READ, StandardOpenOption.WRITE, StandardOpenOption.CREATE);
        for (int i = 0; i < LOCK_STRIPES; i++) {
            locks[i] = new ReentrantReadWriteLock();
        }
    }

    /**
     * Encrypts one plaintext page; the returned buffer has exactly one page of
     * ciphertext and the authentication metadata is durably written to the sidecar.
     */
    public ByteBuffer encrypt(PageId pageId, ByteBuffer plaintext) throws IOException {
        ReentrantReadWriteLock.ReadLock lock = lockFor(pageId).readLock();
        lock.lock();
        try {
            return encryptLocked(pageId, plaintext);
        } finally {
            lock.unlock();
        }
    }

    /**
     * Decrypts one page read from disk. Missing or tampered metadata and a bad
     * GCM tag are surfaced as I/O errors so the caller's existing checksum/WAL
     * recovery path can react.
     */
    public ByteBuffer decrypt(PageId pageId, ByteBuffer ciphertext) throws IOException {
        ReentrantReadWriteLock.ReadLock lock = lockFor(pageId).readLock();
        lock.lock();
        try {
            return decryptLocked(pageId, ciphertext);
        } finally {
            lock.unlock();
        }
    }

    /**
     * Re-encrypts one on-disk page under the current master key, returning the
     * new ciphertext. Decryption falls back to the previous key for pages that
     * have not been rotated yet. The sidecar is updated in the same critical
     * section so a concurrent flush/load of this page cannot observe a mismatch.
     */
    public ByteBuffer reencrypt(PageId pageId, ByteBuffer ciphertext) throws IOException {
        ReentrantReadWriteLock.WriteLock lock = lockFor(pageId).writeLock();
        lock.lock();
        try {
            ByteBuffer plaintext = decryptLocked(pageId, ciphertext);
            return encryptLocked(pageId, plaintext);
        } finally {
            lock.unlock();
        }
    }

    /** Hook invoked under the page lock before a re-encrypted page is made durable. */
    @FunctionalInterface
    public interface BeforeWrite {
        void accept(byte[] oldCiphertext, byte[] oldMetadata) throws IOException;
    }

    /**
     * Atomically (for this page) reads an on-disk page, rewrites it under the
     * current master key and persists both the page bytes and IV/tag record.
     * The page is never read or written outside the per-page write lock, so a
     * concurrent writer cannot make rotation observe a stale page/metadata pair.
     * Both fsyncs run after the lock is released, so a slow disk cannot block
     * concurrent readers or writers of the same page.
     */
    public void reencryptPage(PageId pageId, FileChannel pageChannel, long offset, int pageSize,
                              BeforeWrite beforeWrite) throws IOException {
        ReentrantReadWriteLock.WriteLock lock = lockFor(pageId).writeLock();
        lock.lock();
        try {
            ensureOpen();
            ByteBuffer ciphertext = ByteBuffer.allocate(pageSize);
            readFully(pageChannel, ciphertext, offset);
            ciphertext.flip();
            byte[] oldCiphertext = ciphertext.array().clone();
            byte[] oldMetadata = readMetadata(pageId);
            beforeWrite.accept(oldCiphertext, oldMetadata);
            ByteBuffer plaintext = decryptLocked(pageId, ciphertext);
            ByteBuffer reencrypted = encryptLocked(pageId, plaintext, false);
            writeFully(pageChannel, reencrypted, offset);
        } finally {
            lock.unlock();
        }
        metadata.force(true);
        pageChannel.force(true);
    }

    private static void readFully(FileChannel channel, ByteBuffer buffer, long offset) throws IOException {
        int total = 0;
        while (buffer.hasRemaining()) {
            int read = channel.read(buffer, offset + total);
            if (read < 0) {
                throw new IOException("Truncated page at offset " + offset);
            }
            total += read;
        }
    }

    private static void writeFully(FileChannel channel, ByteBuffer buffer, long offset) throws IOException {
        int total = 0;
        while (buffer.hasRemaining()) {
            int written = channel.write(buffer, offset + total);
            if (written <= 0) {
                throw new IOException("Failed to write page at offset " + offset);
            }
            total += written;
        }
    }

    /** Returns the stored IV/tag record for rotation-journal rollback. */
    public byte[] readMetadataRecord(PageId pageId) throws IOException {
        ReentrantReadWriteLock.ReadLock lock = lockFor(pageId).readLock();
        lock.lock();
        try {
            return readMetadata(pageId);
        } finally {
            lock.unlock();
        }
    }

    /** Restores an IV/tag record during rotation-journal recovery. */
    public void restoreMetadata(PageId pageId, byte[] metadataRecord) throws IOException {
        ReentrantReadWriteLock.WriteLock lock = lockFor(pageId).writeLock();
        lock.lock();
        try {
            writeMetadata(pageId, metadataRecord);
        } finally {
            lock.unlock();
        }
    }

    /** The key-switching cipher used by KeyRotationManager. */
    public RotatingTdeCipher getRotatingCipher() {
        return cipher;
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

    private ByteBuffer encryptLocked(PageId pageId, ByteBuffer plaintext) throws IOException {
        return encryptLocked(pageId, plaintext, true);
    }

    private ByteBuffer encryptLocked(PageId pageId, ByteBuffer plaintext, boolean forceMetadata)
            throws IOException {
        ensureOpen();
        int pageSize = plaintext.remaining();
        byte[] plain = new byte[pageSize];
        plaintext.duplicate().get(plain);

        byte[] iv = cipher.newIv();
        byte[] sealedPage;
        try {
            sealedPage = cipher.encrypt(plain, iv);
        } catch (GeneralSecurityException e) {
            throw new IOException("AES-GCM encryption failed for page " + pageId, e);
        }
        if (sealedPage.length != pageSize + TdeCipher.TAG_LENGTH) {
            throw new IOException("Unexpected encrypted page length: " + sealedPage.length);
        }

        byte[] metadataRecord = new byte[METADATA_LENGTH];
        System.arraycopy(iv, 0, metadataRecord, 0, TdeCipher.IV_LENGTH);
        System.arraycopy(sealedPage, pageSize, metadataRecord, TdeCipher.IV_LENGTH, TdeCipher.TAG_LENGTH);
        writeMetadata(pageId, metadataRecord, forceMetadata);

        return ByteBuffer.wrap(sealedPage, 0, pageSize);
    }

    private ByteBuffer decryptLocked(PageId pageId, ByteBuffer ciphertext) throws IOException {
        ensureOpen();
        int pageSize = ciphertext.remaining();
        byte[] metadataRecord = readMetadata(pageId);
        byte[] iv = Arrays.copyOfRange(metadataRecord, 0, TdeCipher.IV_LENGTH);
        byte[] tag = Arrays.copyOfRange(metadataRecord, TdeCipher.IV_LENGTH, METADATA_LENGTH);

        byte[] sealedPage = new byte[pageSize + TdeCipher.TAG_LENGTH];
        ciphertext.duplicate().get(sealedPage, 0, pageSize);
        System.arraycopy(tag, 0, sealedPage, pageSize, TdeCipher.TAG_LENGTH);

        byte[] plain;
        try {
            plain = cipher.decrypt(sealedPage, iv);
        } catch (GeneralSecurityException e) {
            throw new IOException("AES-GCM authentication failed for page " + pageId
                    + " (wrong master key or corrupted page)", e);
        }
        if (plain.length != pageSize) {
            throw new IOException("Unexpected decrypted page length: " + plain.length);
        }
        return ByteBuffer.wrap(plain);
    }

    private ReentrantReadWriteLock lockFor(PageId pageId) {
        return locks[(int) Math.floorMod(pageId.pageNum(), LOCK_STRIPES)];
    }

    private void writeMetadata(PageId pageId, byte[] metadataRecord) throws IOException {
        writeMetadata(pageId, metadataRecord, true);
    }

    private void writeMetadata(PageId pageId, byte[] metadataRecord, boolean force) throws IOException {
        long offset = pageId.pageNum() * (long) METADATA_LENGTH;
        writeFully(offset, metadataRecord);
        if (force) {
            metadata.force(true);
        }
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
        byte[] metadataRecord = buffer.array();
        for (byte b : metadataRecord) {
            if (b != 0) {
                return metadataRecord;
            }
        }
        throw new IOException("Empty TDE metadata for page " + pageId + " in " + metadataPath);
    }

    private void writeFully(long offset, byte[] metadataRecord) throws IOException {
        ByteBuffer buffer = ByteBuffer.wrap(metadataRecord);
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
