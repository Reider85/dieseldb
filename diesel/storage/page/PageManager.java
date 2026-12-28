package diesel.storage.page;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import diesel.wal.WALEntry;
import diesel.wal.WALOpcode;
import diesel.wal.WALManager;
import diesel.checksum.ChecksummedPage;
import diesel.checksum.PageValidator;
import diesel.observability.MetricsRegistry;
import diesel.storage.tablespace.Tablespace;
import diesel.storage.tablespace.TablespaceRegistry;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * PageManager: manages page storage, BufferPool integration, and file I/O.
 * <p>
 * Owns a BufferPool and wires itself as PageFlusher/PageLoader for disk operations.
 * Provides:
 * - readPage(PageId) → pins page from pool (loads from disk on miss)
 * - writePage(Page) → ensures residency and marks dirty
 * - allocatePage(long) → extends file, returns new PageId
 * - flush() → flushes dirty pages and forces file sync
 * <p>
 * Thread-safe: external synchronization required for multi-page operations.
 */
public final class PageManager implements PageFlusher, PageLoader, AutoCloseable {
    private static final Logger LOGGER = LoggerFactory.getLogger(PageManager.class);

    
    /** Default page size (8KB) */
    public static final int PAGE_SIZE = PageConfig.PAGE_SIZE_8K;
    private static final String GOT_SUFFIX = ", got ";
    private static final String PAGE_PREFIX = "page ";

    private final Path file;
    private final int pageSize;
    private final BufferPool pool;
    private final FileChannelIO io;
    /**
     * Optional transparent page cipher. When set, bytes crossing the physical
     * I/O boundary are encrypted on write and decrypted on read; plaintext
     * pages remain cached in the buffer pool (prompt4 #123).
     */
    private final PageCipher cipher;
    private final TablespaceRegistry tablespaceRegistry;
    private final Map<Long, PageStore> extraStores = new ConcurrentHashMap<>();
    private final AtomicLong nextFilePageNum = new AtomicLong(0);
    private final AtomicBoolean closed = new AtomicBoolean(false);

    private static final class PageStore {
        private final FileChannelIO io;
        private final PageCipher cipher;
        private final AtomicLong watermark = new AtomicLong();

        private PageStore(FileChannelIO io, PageCipher cipher, int pageSize) throws IOException {
            this.io = io;
            this.cipher = cipher;
            long size = io.size();
            if (size > 0) {
                watermark.set(size / pageSize);
            }
        }
    }
    /**
     * Write gate for checkpoint synchronization. Set by CheckpointManager
     * to block page writes during checkpoint. Nullable.
     */
    private volatile java.util.concurrent.locks.ReadWriteLock writeGate;

    /**
     * WAL manager for page recovery from WAL entries. Nullable until wired by Database.
     */
    private WALManager walManager;

    /**
     * Creates a PageManager that owns its BufferPool.
     *
     * @param file path to the page file
     * @param capacityPages maximum number of pages to cache in memory
     * @param pageSize page size in bytes
     * @throws IOException if file cannot be opened or extended
     */
    public PageManager(Path file, int capacityPages, int pageSize) throws IOException {
        this(file, capacityPages, pageSize, null);
    }

    /**
     * Creates a PageManager with an optional transparent page cipher.
     *
     * @param file path to the page file
     * @param capacityPages maximum number of pages to cache in memory
     * @param pageSize page size in bytes
     * @param cipher page cipher for at-rest encryption, or {@code null} for plaintext storage
     * @throws IOException if file cannot be opened or extended
     */
    public PageManager(Path file, int capacityPages, int pageSize, PageCipher cipher) throws IOException {
        this(file, capacityPages, pageSize, cipher, null);
    }

    public PageManager(Path file, int capacityPages, int pageSize, PageCipher cipher,
                       TablespaceRegistry tablespaceRegistry) throws IOException {
        this.file = file;
        this.pageSize = pageSize;
        this.io = new FileChannelIO(file, pageSize);
        this.cipher = cipher;
        this.tablespaceRegistry = tablespaceRegistry;
        this.pool = new BufferPool(capacityPages, pageSize, this, this);

        long fileSize = io.size();
        if (fileSize > 0) {
            this.nextFilePageNum.set(fileSize / pageSize);
        }
    }

    private PageStore resolveStore(long tablespaceId) throws IOException {
        if (tablespaceId == 0 || tablespaceRegistry == null) {
            return new PageStore(io, cipher, pageSize);
        }
        return extraStores.computeIfAbsent(tablespaceId, id -> {
            Tablespace tablespace = tablespaceRegistry.getTablespace(id);
            Path pageFile = tablespace.getPageFile();
            try {
                PageCipher pageCipher = tablespace.getCipher() == null
                        ? null : new PageCipher(pageFile, tablespace.getCipher());
                return new PageStore(new FileChannelIO(pageFile, pageSize), pageCipher, pageSize);
            } catch (IOException e) {
                throw new java.util.concurrent.CompletionException(e);
            }
        });
    }

    public PageCipher getPageCipher(long tablespaceId) throws IOException {
        PageCipher found = resolveStore(tablespaceId).cipher;
        return found == null ? cipher : found;
    }

    /**
     * Creates a PageManager with default page size from config.
     *
     * @param file path to the page file
     * @param capacityPages maximum number of pages to cache in memory
     * @throws IOException if file cannot be opened or page size is invalid
     */
    public PageManager(Path file, int capacityPages) throws IOException {
        this(file, capacityPages, PageConfig.getPageSize());
    }

    /**
     * Factory method that creates a PageManager and its BufferPool.
     *
     * @param file path to the page file
     * @param capacityPages maximum number of pages to cache in memory
     * @param pageSize page size in bytes
     * @return new PageManager instance
     * @throws IOException on file or initialization failure
     */
    public static PageManager open(Path file, int capacityPages, int pageSize) throws IOException {
        return new PageManager(file, capacityPages, pageSize);
    }

    /**
     * Factory method with an optional transparent page cipher.
     *
     * @param file path to the page file
     * @param capacityPages maximum number of pages to cache in memory
     * @param pageSize page size in bytes
     * @param cipher page cipher, or {@code null} for plaintext storage
     * @return new PageManager instance
     * @throws IOException on file or initialization failure
     */
    public static PageManager open(Path file, int capacityPages, int pageSize, PageCipher cipher) throws IOException {
        return new PageManager(file, capacityPages, pageSize, cipher);
    }

    public static PageManager open(Path file, int capacityPages, int pageSize, PageCipher cipher,
                                   TablespaceRegistry tablespaceRegistry) throws IOException {
        return new PageManager(file, capacityPages, pageSize, cipher, tablespaceRegistry);
    }

    public static PageManager open(Path file, int capacityPages, PageCipher cipher,
                                   TablespaceRegistry tablespaceRegistry) throws IOException {
        return new PageManager(file, capacityPages, PageConfig.getPageSize(), cipher, tablespaceRegistry);
    }

    /**
     * Factory method with default page size.
     *
     * @param file path to the page file
     * @param capacityPages maximum number of pages to cache in memory
     * @return new PageManager instance
     * @throws IOException on file or initialization failure
     */
    public static PageManager open(Path file, int capacityPages) throws IOException {
        return new PageManager(file, capacityPages, PageConfig.getPageSize());
    }

    /**
     * Factory method with default page size and an optional transparent page cipher.
     *
     * @param file path to the page file
     * @param capacityPages maximum number of pages to cache in memory
     * @param cipher page cipher, or {@code null} for plaintext storage
     * @return new PageManager instance
     * @throws IOException on file or initialization failure
     */
    public static PageManager open(Path file, int capacityPages, PageCipher cipher) throws IOException {
        return new PageManager(file, capacityPages, PageConfig.getPageSize(), cipher);
    }

    /**
     * Returns the owned BufferPool for JMX or advanced operations.
     *
     * @return the BufferPool instance
     */
    public BufferPool getBufferPool() {
        return pool;
    }

    /**
     * Returns the page size in bytes.
     *
     * @return the page size
     */
    public int pageSize() {
        return pageSize;
    }

    /**
     * Sets the write gate for checkpoint synchronization.
     * Called by CheckpointManager to inject the write gate.
     * PageManager.writePage and allocatePage will acquire the read lock
     * when this gate is not null.
     *
     * @param writeGate the write gate, or null to disable
     */
    public void setWriteGate(java.util.concurrent.locks.ReadWriteLock writeGate) {
        this.writeGate = writeGate;
    }

    /**
     * Reads a page by pinning it from the pool.
     * If not resident, loads from disk via PageLoader.
     *
     * @param pageId identifies the page to read
     * @return pinned page handle (use try-with-resources)
     * @throws IOException if page cannot be loaded or pinned
     */
    public PinnedPage readPage(PageId pageId) throws IOException {
        if (pageId == null) {
            throw new IllegalArgumentException("pageId must not be null");
        }
        return pool.pin(pageId, this);
    }

    /**
     * Writes a page by ensuring it's resident in the pool and marking it dirty.
     * Physical write occurs on flush or eviction.
     *
     * @param page the page to write
     * @throws IOException if page cannot be made resident
     */
    public void writePage(Page page) throws IOException {
        if (page == null) {
            throw new IllegalArgumentException("page must not be null");
        }
        if (page.getPageSize() != pageSize) {
            throw new IllegalArgumentException("page size mismatch: expected " + pageSize + GOT_SUFFIX + page.getPageSize());
        }

        // Acquire write gate read lock if present
        if (writeGate != null) {
            writeGate.readLock().lock();
        }

        try {
            // Update checksum before writing
            ChecksummedPage.updateChecksum(page);
            
            // Ensure page is resident (insert returns pinned handle)
            insertResidentPage(page);
        } finally {
            if (writeGate != null) {
                writeGate.readLock().unlock();
            }
        }
    }

    private void insertResidentPage(Page page) throws IOException {
        try (PinnedPage pinned = pool.insert(page)) {
            // insert() keeps the existing frame instance when the PageId is
            // already resident (e.g. after allocatePage) — copy the argument
            // page's content (data + header) into the resident frame so the
            // data is not lost.
            Page resident = pinned.getPage();
            if (resident != page) {
                resident.copyContentFrom(page);
            } else {
                resident.setDirty(true);
            }
            // Unpin immediately - the page is now resident in the pool
        }
    }

    /**
     * Allocates a new page in the file and returns its PageId.
     * Extends the file if needed and inserts the empty page into the pool.
     *
     * @param tablespaceId tablespace identifier (currently unused, reserved for future multi-tablespace)
     * @return PageId of the newly allocated page
     * @throws IOException if file cannot be extended or page inserted
     */
    public PageId allocatePage(long tablespaceId) throws IOException {
        // Acquire write gate read lock if present
        if (writeGate != null) {
            writeGate.readLock().lock();
        }

        try {
            PageStore store = resolveStore(tablespaceId);
            long pageNum = store.watermark.getAndIncrement();
            if (tablespaceId == 0 || tablespaceRegistry == null) {
                nextFilePageNum.set(store.watermark.get());
            }
            PageId pageId = new PageId(tablespaceId, 1, pageNum);

            long requiredSize = (pageNum + 1L) * pageSize;
            store.io.extendTo(requiredSize);

            // Create empty page and insert into pool (will be pinned)
            Page newPage = new Page(pageId, pageSize);
            insertEmptyPage(newPage);
            return pageId;
        } finally {
            if (writeGate != null) {
                writeGate.readLock().unlock();
            }
        }
    }

    private void insertEmptyPage(Page newPage) throws IOException {
        try (PinnedPage pinned = pool.insert(newPage)) {
            // Mark dirty so it gets written on flush
            newPage.setDirty(true);
        }
    }

    /**
     * Applies a physical page-image WAL entry idempotently (ARIES redo,
     * prompt 4 #18).
     *
     * <p>The entry's after-image is a full serialized page; it replaces the
     * current page content and stamps the page LSN with the record's LSN.
     * If the on-disk page already carries an LSN greater than or equal to the
     * record's LSN the record was applied by an earlier recovery pass and the
     * call is a no-op ({@code false}) — redo can therefore be re-run safely.
     *
     * <p>A page beyond the current end of file is created by the redo pass
     * (allocation redo); the allocator watermark is advanced so a later
     * {@link #allocatePage(long)} cannot overwrite it. Physical durability of
     * the applied image is the caller's responsibility ({@link #flush()} is
     * invoked by {@code RedoPhase} after the pass).
     *
     * @param entry the WAL entry; must be a {@link WALOpcode#PAGE_IMAGE} record
     * @return {@code true} if the after-image was applied, {@code false} if the
     *         page already satisfied the LSN check (already redone)
     * @throws IOException if reading the current page or installing the image fails
     * @throws IllegalArgumentException if the entry is not a page-image record,
     *         has no after-image, or the image page size differs from this manager
     */
    public boolean applyRedo(WALEntry entry) throws IOException {
        if (entry == null) {
            throw new IllegalArgumentException("entry must not be null");
        }
        if (entry.getOp() != WALOpcode.PAGE_IMAGE) {
            throw new IllegalArgumentException("Not a page-image record: " + entry.getOp());
        }
        if (!entry.hasAfterImage()) {
            throw new IllegalArgumentException("Page-image record lsn=" + entry.getLsn() + " has no after-image");
        }

        Page image = Page.readFrom(ByteBuffer.wrap(entry.getAfterImage()));
        if (image.getPageSize() != pageSize) {
            throw new IllegalArgumentException("Page size mismatch in record lsn=" + entry.getLsn()
                    + ": expected " + pageSize + GOT_SUFFIX + image.getPageSize());
        }
        PageId pageId = image.getPageId();

        // LSN check: compare against the persisted page state. A page not yet
        // covered by the file has never been written, so it cannot satisfy the
        // check and must be created from the after-image.
        long currentLsn = -1L;
        long offset = pageId.fileOffset(pageSize);
        PageStore redoStore = resolveStore(pageId.tablespaceId());
        if (offset >= 0 && offset + pageSize <= redoStore.io.size()) {
            try (PinnedPage pinned = readPage(pageId)) {
                currentLsn = pinned.getPage().getLsn();
            } catch (IOException e) {
                // Page is corrupted or unreadable - treat as not yet redone (currentLsn = -1)
                // so the after-image will be applied to fix the corruption
                currentLsn = -1L;
            }
        }
        if (currentLsn >= entry.getLsn()) {
            return false; // already redone — idempotent skip
        }

        image.setLsn(entry.getLsn()); // marks the image dirty
        writePage(image);
        // Redo may create a page past the allocator's watermark; advance it so
        // allocatePage cannot hand out an address that already holds data.
        redoStore.watermark.accumulateAndGet(pageId.pageNum() + 1, Math::max);
        if (pageId.tablespaceId() == 0 || tablespaceRegistry == null) {
            nextFilePageNum.accumulateAndGet(pageId.pageNum() + 1, Math::max);
        }
        return true;
    }

    /**
     * Flushes all dirty pages to disk and forces file sync.
     *
     * @throws IOException on flush or sync failure
     */
    public void flush() throws IOException {
        pool.flushDirty();
        io.force();
        for (PageStore store : extraStores.values()) {
            store.io.force();
        }
    }

    /**
     * Closes the PageManager: flushes dirty pages, closes file channel, and closes pool.
     * Idempotent and safe to call multiple times.
     *
     * @throws IOException on flush or close failure
     */
    @Override
    public void close() throws IOException {
        if (!closed.compareAndSet(false, true)) {
            return; // already closed — idempotent
        }
        try {
            flush();
        } finally {
            cleanupTempFiles();
            io.close();
            closeExtraStores();
            pool.close();
            if (cipher != null) {
                cipher.close();
            }
        }
    }

    private void closeExtraStores() throws IOException {
        IOException failure = null;
        for (PageStore store : extraStores.values()) {
            try {
                store.io.close();
            } catch (IOException e) {
                failure = e;
            }
            if (store.cipher != null) {
                try {
                    store.cipher.close();
                } catch (IOException e) {
                    failure = e;
                }
            }
        }
        extraStores.clear();
        if (failure != null) {
            throw failure;
        }
    }

    /**
     * Simulates a crash: closes the file and discards all dirty pages without
     * flushing them to disk. Used by crash-recovery tests to verify that
     * unflushed data is lost on a crash.
     *
     * @throws IOException on close failure
     */
    public void closeDiscardingDirty() throws IOException {
        if (!closed.compareAndSet(false, true)) {
            return; // already closed — idempotent
        }
        try {
            pool.abandon();
        } finally {
            closeIoAndCipher();
        }
    }

    private void closeIoAndCipher() throws IOException {
        try {
            io.close();
            closeExtraStores();
        } finally {
            if (cipher != null) {
                cipher.close();
            }
        }
    }

    // --- PageFlusher implementation (called by BufferPool under lock) ---

    /**
     * Flushes a dirty page to disk at its PageId's offset.
     * Called by BufferPool during eviction or flushDirty().
     *
     * @param page the dirty page to flush
     * @throws IOException on write failure
     */
    @Override
    public void flush(Page page) throws IOException {
        if (page == null) {
            throw new IllegalArgumentException("page must not be null");
        }
        if (page.getPageSize() != pageSize) {
            throw new IllegalArgumentException("page size mismatch: expected " + pageSize + GOT_SUFFIX + page.getPageSize());
        }

        // Compute and store checksum before writing (Prompt4 #52)
        ChecksummedPage.updateChecksum(page);
        
        ByteBuffer buffer = ByteBuffer.allocate(pageSize);
        page.writeTo(buffer);
        buffer.flip();
        PageStore store = resolveStore(page.getPageId().tablespaceId());
        if (store.cipher != null) {
            buffer = store.cipher.encrypt(page.getPageId(), buffer);
        }
        store.io.writePage(page.getPageId(), buffer);
    }

    // --- PageLoader implementation (called by BufferPool under lock) ---

    /**
     * Loads a page from disk when it's not resident in the pool.
     * Called by BufferPool during pin miss.
     *
     * @param pageId identifies the page to load
     * @return the loaded page (must be clean), or null if page doesn't exist
     * @throws IOException on read failure or page format error
     */
    @Override
    public Page load(PageId pageId) throws IOException {
        if (pageId == null) {
            throw new IllegalArgumentException("pageId must not be null");
        }

        PageStore store = resolveStore(pageId.tablespaceId());
        long offset = pageId.fileOffset(pageSize);
        if (offset + pageSize > store.io.size()) {
            return null;
        }

        try {
            ByteBuffer buffer = store.io.readPage(pageId);
            if (store.cipher != null) {
                buffer = store.cipher.decrypt(pageId, buffer);
            }
            Page page = Page.readFrom(buffer);
            page.setDirty(false); // loaded from disk - content is clean
            
            // Verify checksum (Prompt4 #52)
            verifyOrRecoverPage(page, pageId);
            
            return page;
        } catch (PageFormatException e) {
            throw new IOException("corrupt page " + pageId + " at offset " + offset, e);
        }
    }

    private void verifyOrRecoverPage(Page page, PageId pageId) throws IOException {
        try {
            PageValidator.validate(page);
        } catch (PageCorruptedException e) {
            // Attempt recovery from WAL if available
            if (page.getLsn() <= 0) {
                throw new IOException(PAGE_PREFIX + pageId + " failed checksum verification and no WAL available for recovery", e);
            }
            recoverPageOrThrow(page, pageId, e);
        }
    }

    private void recoverPageOrThrow(Page page, PageId pageId, PageCorruptedException cause) throws IOException {
        try {
            boolean recovered = recoverPageFromWal(page, pageId);
            if (!recovered) {
                throw new IOException(PAGE_PREFIX + pageId + " failed checksum verification and could not be recovered from WAL", cause);
            }
            // Recovery succeeded, verify again
            PageValidator.validate(page);
        } catch (IOException recoveryException) {
            throw new IOException(PAGE_PREFIX + pageId + " failed checksum verification and recovery failed", cause);
        }
    }

    // --- Package-private helpers for tests ---

    /**
     * Returns the current file size in bytes.
     *
     * @throws IOException if size cannot be determined
     */
    public long getFileSize() throws IOException {
        return io.size();
    }

    /**
     * Returns the next allocated page number (for testing).
     *
     * @return the page number that will be allocated next
     */
    public long getNextPageNum() {
        return nextFilePageNum.get();
    }

    /**
     * Returns the I/O mode for testing.
     *
     * @return the current I/O mode string
     */
    public String getIoMode() {
        return io.getIoMode();
    }
    
    /**
     * Returns the FileChannelIO for testing.
     *
     * @return the FileChannelIO instance
     */
    public FileChannelIO getFileChannelIO() {
        return io;
    }

    /**
     * Returns the transparent page cipher, or {@code null} when at-rest
     * encryption is disabled.
     */
    public PageCipher getPageCipher() {
        return cipher;
    }
    
    /**
     * Returns the path to the page file.
     * Used by PageScrubber and other components for direct file access.
     *
     * @return the page file path
     */
    public Path getPageFile() {
        return file;
    }

    /**
     * Sets the WAL manager for page recovery from WAL entries.
     * Called by Database after creating both PageManager and WALManager.
     * 
     * @param walManager the WAL manager to use for recovery
     */
    public void setWalManager(WALManager walManager) {
        this.walManager = walManager;
    }
    
    /**
     * Attempts to recover a corrupted page from WAL entries.
     * 
     * @param page the corrupted page to recover
     * @param pageId the page ID
     * @return true if recovery succeeded, false if still corrupted
     * @throws IOException if WAL operations fail
     */
    private boolean recoverPageFromWal(Page page, PageId pageId) throws IOException {
        if (walManager == null) {
            return false;
        }
        
        long pageLsn = page.getLsn();
        if (pageLsn <= 0) {
            return false; // No LSN, cannot recover
        }
        
        try {
            // Find all WAL entries for this pageId from pageLsn onwards
            List<WALEntry> entries = walManager.readRange(pageLsn, Long.MAX_VALUE);
            
            // Apply PAGE_IMAGE entries in order (newest wins)
            Page recoveredPage = null;
            for (WALEntry entry : entries) {
                if (entry.getOp() == WALOpcode.PAGE_IMAGE) {
                    // Check if this entry is for our pageId by reading the image
                    Page image = Page.readFrom(ByteBuffer.wrap(entry.getAfterImage()));
                    if (image.getPageId().equals(pageId)) {
                        // Apply the after-image
                        recoveredPage = image;
                        recoveredPage.setLsn(entry.getLsn()); // Update to the LSN of this entry
                    }
                }
            }
            
            if (recoveredPage != null) {
                // Copy the recovered content back to the original page
                page.copyContentFrom(recoveredPage);
                page.syncHeader(); // Ensure header is synced with new data
                ChecksummedPage.updateChecksum(page); // Recompute checksum for recovered page
                return true;
            }
            
            return false;
        } catch (IOException e) {
            throw new IOException("Failed to recover page " + pageId + " from WAL", e);
        }
    }
    
    /**
     * Cleans up leftover temporary files from interrupted atomic writes.
     * Called during close() to ensure no temp files remain after shutdown.
     */
    private void cleanupTempFiles() throws IOException {
        Path tempFile = AtomicFileWriter.tmpPath(file);
        if (Files.exists(tempFile)) {
            try {
                Files.delete(tempFile);
            } catch (IOException e) {
                // Log but don't fail the close operation
                LOGGER.warn("Warning: failed to delete temp file: {} - {}", tempFile, e.getMessage());
            }
        }
    }
}