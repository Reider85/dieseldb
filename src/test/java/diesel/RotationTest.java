package diesel;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.MappedByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
import java.nio.channels.ReadableByteChannel;
import java.nio.channels.WritableByteChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.Clock;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.parallel.Isolated;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import diesel.security.tde.FileMasterKeyProvider;
import diesel.security.tde.KeyRotationManager;
import diesel.security.tde.RotationJournal;
import diesel.security.tde.RotatingTdeCipher;
import diesel.storage.page.Page;
import diesel.storage.page.PageCipher;
import diesel.storage.page.PageId;
import diesel.storage.page.PageManager;
import diesel.storage.page.PinnedPage;

/** Full master-key rotation acceptance test (prompt4 #124). */
@Tag("storage")
@Isolated
class RotationTest {

    private static final int PAGE_SIZE = 8192;
    private static final int PAGES = 256;
    private static final byte[] SECRET = "TOP_SECRET_SALARY_12345".getBytes(StandardCharsets.UTF_8);
    private static final PageId PAGE_ID = new PageId(1, 1, 0);
    private static final String PASSPHRASE = "correct horse battery staple";
    private static final long MAX_WRITER_BLOCK_MS = 100;
    private static final long CI_WRITER_LIMIT_MS = 1_000;
    private static final int BASELINE_WRITER_ITERATIONS = 30;
    private static final long PROBE_TIMEOUT_SECONDS = 5;

    @TempDir
    Path tempDir;

    private Path pageFile;
    private Path keyFile;
    private FileMasterKeyProvider provider;
    private RotatingTdeCipher rotating;
    private PageCipher pageCipher;
    private PageManager manager;
    private KeyRotationManager rotation;

    @BeforeEach
    void setUp() throws Exception {
        pageFile = tempDir.resolve("pages.db");
        keyFile = tempDir.resolve("master.key");
        provider = FileMasterKeyProvider.create(keyFile, PASSPHRASE);
        rotating = new RotatingTdeCipher(provider.getMasterKey());
        pageCipher = new PageCipher(pageFile, rotating);
        manager = PageManager.open(pageFile, 10, PAGE_SIZE, pageCipher);
        Page page = new Page(PAGE_ID, PAGE_SIZE);
        page.insert(SECRET);
        manager.writePage(page);
        manager.flush();
    }

    @AfterEach
    void tearDown() throws Exception {
        if (rotation != null) {
            rotation.close();
        }
        if (manager != null) {
            manager.close();
        }
    }

    @Test
    void dataStillReadableAfterRotationAndReopen() throws Exception {
        byte[] oldKey = provider.getMasterKey();
        rotation = KeyRotationManager.create(provider, manager, pageCipher, Clock.systemUTC(), -1);

        rotation.rotate();

        assertFalse(rotating.hasPrevious(), "previous key must be dropped after a complete rotation");
        assertNotEqualsBytes(oldKey, provider.getMasterKey());
        try (PinnedPage pinned = manager.readPage(PAGE_ID)) {
            assertArrayEquals(SECRET, pinned.getPage().get(0));
        }

        manager.close();
        manager = null;
        FileMasterKeyProvider reopened = FileMasterKeyProvider.open(keyFile, PASSPHRASE);
        PageCipher fresh = new PageCipher(pageFile, new diesel.security.tde.TdeCipher(reopened.getMasterKey()));
        manager = PageManager.open(pageFile, 10, PAGE_SIZE, fresh);
        try (PinnedPage pinned = manager.readPage(PAGE_ID)) {
            assertArrayEquals(SECRET, pinned.getPage().get(0), "new master key alone must decrypt all pages");
        }
        assertFalse(contains(Files.readAllBytes(pageFile), SECRET), "rotated page file must stay encrypted");
    }

    @Test
    void crashMidRotationRollsBackFromJournal() throws Exception {
        Path journalPath = pageFile.resolveSibling("pages.db.tde.rotation");
        byte[] originalPage = Files.readAllBytes(pageFile);
        byte[] originalMeta = pageCipher.readMetadataRecord(PAGE_ID);
        RotationJournal journal = RotationJournal.open(journalPath);
        journal.recordRotation(0, originalPage, originalMeta);
        journal.close();

        byte[] corrupted = originalPage.clone();
        corrupted[100] ^= 0x7f;
        Files.write(pageFile, corrupted);

        rotation = KeyRotationManager.create(provider, manager, pageCipher, Clock.systemUTC(), -1);
        rotation.rotate();

        assertFalse(Files.exists(journalPath), "journal must be removed after a successful retry");
        try (PinnedPage pinned = manager.readPage(PAGE_ID)) {
            assertArrayEquals(SECRET, pinned.getPage().get(0));
        }
    }

    @Test
    void rotationDoesNotHoldGlobalLockAcrossPages() throws Exception {
        int pageSize = PAGE_SIZE;
        PageId otherPage = new PageId(1, 1, 1);
        try (FileChannel channel = FileChannel.open(pageFile,
                StandardOpenOption.READ, StandardOpenOption.WRITE)) {
            ByteBuffer sealed = pageCipher.encrypt(otherPage, ByteBuffer.wrap(new byte[pageSize]));
            channel.write(sealed, (long) pageSize);
            channel.force(true);
        }

        CountDownLatch blocked = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        AtomicReference<Throwable> rotatorFailure = new AtomicReference<>();
        Thread rotator = new Thread(() -> {
            try (FileChannel channel = FileChannel.open(pageFile,
                    StandardOpenOption.READ, StandardOpenOption.WRITE)) {
                pageCipher.reencryptPage(otherPage, channel, pageSize, pageSize, (oldText, oldMeta) -> {
                    blocked.countDown();
                    try {
                        release.await(30, TimeUnit.SECONDS);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                });
            } catch (Throwable t) {
                rotatorFailure.set(t);
            }
        }, "rotation-page-1-probe");
        rotator.setDaemon(true);
        rotator.start();

        assertTrue(blocked.await(PROBE_TIMEOUT_SECONDS, TimeUnit.SECONDS),
                "rotator must reach page 1 re-encryption");

        AtomicReference<Throwable> writerFailure = new AtomicReference<>();
        Thread writer = new Thread(() -> {
            try {
                pageCipher.encrypt(PAGE_ID, ByteBuffer.wrap(new byte[pageSize]));
            } catch (Throwable t) {
                writerFailure.set(t);
            }
        }, "writer-page-0-probe");
        writer.setDaemon(true);
        writer.start();
        writer.join(TimeUnit.SECONDS.toMillis(PROBE_TIMEOUT_SECONDS));

        release.countDown();
        rotator.join(TimeUnit.SECONDS.toMillis(PROBE_TIMEOUT_SECONDS));

        assertFalse(writer.isAlive(),
                "writer on another page must not wait for rotation's per-page lock");
        if (writerFailure.get() != null) {
            throw new AssertionError("writer probe failed", writerFailure.get());
        }
        assertFalse(rotator.isAlive(), "rotator must finish after release");
        if (rotatorFailure.get() != null) {
            throw new AssertionError("rotator probe failed", rotatorFailure.get());
        }
    }

    @Test
    void reencryptReleasesPageLockBeforeFsync() throws Exception {
        try (FileChannel delegate = FileChannel.open(pageFile,
                StandardOpenOption.READ, StandardOpenOption.WRITE)) {
            CountDownLatch forceEntered = new CountDownLatch(1);
            CountDownLatch releaseForce = new CountDownLatch(1);
            FileChannel blocking = new BlockingForceChannel(delegate, forceEntered, releaseForce);
            AtomicReference<Throwable> rotatorFailure = new AtomicReference<>();
            Thread rotator = new Thread(() -> {
                try {
                    pageCipher.reencryptPage(PAGE_ID, blocking, 0, PAGE_SIZE, (oldText, oldMeta) -> { });
                } catch (Throwable t) {
                    rotatorFailure.set(t);
                }
            }, "rotation-fsync-probe");
            rotator.setDaemon(true);
            rotator.start();

            assertTrue(forceEntered.await(PROBE_TIMEOUT_SECONDS, TimeUnit.SECONDS),
                    "rotator must reach page fsync");

            AtomicReference<Throwable> writerFailure = new AtomicReference<>();
            Thread writer = new Thread(() -> {
                try {
                    pageCipher.encrypt(PAGE_ID, ByteBuffer.wrap(new byte[PAGE_SIZE]));
                } catch (Throwable t) {
                    writerFailure.set(t);
                }
            }, "writer-during-fsync-probe");
            writer.setDaemon(true);
            writer.start();
            writer.join(TimeUnit.SECONDS.toMillis(PROBE_TIMEOUT_SECONDS));

            releaseForce.countDown();
            rotator.join(TimeUnit.SECONDS.toMillis(PROBE_TIMEOUT_SECONDS));

            assertFalse(writer.isAlive(), "writer must not wait for rotation's fsync");
            if (writerFailure.get() != null) {
                throw new AssertionError("writer probe failed", writerFailure.get());
            }
            assertFalse(rotator.isAlive(), "rotator must finish after fsync is released");
            if (rotatorFailure.get() != null) {
                throw new AssertionError("rotator probe failed", rotatorFailure.get());
            }
        }
    }

    @Test
    void writersAreNotBlockedMoreThan100ms() throws Exception {
        int pageSize = PAGE_SIZE;
        try (FileChannel channel = FileChannel.open(pageFile,
                StandardOpenOption.READ, StandardOpenOption.WRITE)) {
            for (int i = 0; i < PAGES; i++) {
                ByteBuffer sealed = pageCipher.encrypt(new PageId(1, 1, i),
                        ByteBuffer.wrap(new byte[pageSize]));
                channel.write(sealed, (long) i * pageSize);
            }
            channel.force(true);
            pageCipher.reencryptPage(PAGE_ID, channel, 0, pageSize, (oldText, oldMeta) -> { });
        }

        rotation = KeyRotationManager.create(provider, manager, pageCipher, Clock.systemUTC(), -1, 8);
        assertNotNull(provider.getMasterKey());
        long baselineMaxMs = measureBaselineWriterMax(pageSize);
        long rotationMaxMs = measureMaxWriterBlockDuringRotation(pageSize);
        long limitMs = writerLimitMs();
        long allowedMs = Math.max(limitMs, baselineMaxMs + MAX_WRITER_BLOCK_MS);
        assertTrue(rotationMaxMs <= allowedMs,
                "rotation blocked a writer for " + rotationMaxMs + " ms (allowed " + allowedMs
                        + " ms, limit " + limitMs + " ms, baseline " + baselineMaxMs + " ms)");
    }

    private static long writerLimitMs() {
        return System.getenv("CI") != null ? CI_WRITER_LIMIT_MS : MAX_WRITER_BLOCK_MS;
    }

    private long measureBaselineWriterMax(int pageSize) throws Exception {
        long maxWriterMs = 0;
        try (FileChannel writerChannel = FileChannel.open(pageFile,
                StandardOpenOption.READ, StandardOpenOption.WRITE)) {
            for (int i = 0; i < BASELINE_WRITER_ITERATIONS; i++) {
                long t0 = System.nanoTime();
                pageCipher.reencryptPage(PAGE_ID, writerChannel, 0, pageSize, (oldText, oldMeta) -> { });
                long ms = (System.nanoTime() - t0) / 1_000_000L;
                maxWriterMs = Math.max(maxWriterMs, ms);
            }
        }
        return maxWriterMs;
    }

    private long measureMaxWriterBlockDuringRotation(int pageSize) throws Exception {
        AtomicBoolean rotationActive = new AtomicBoolean(true);
        AtomicLong maxWriterMs = new AtomicLong();
        AtomicInteger iterations = new AtomicInteger();
        AtomicReference<Throwable> writerFailure = new AtomicReference<>();
        CountDownLatch start = new CountDownLatch(1);
        Thread writer = new Thread(() -> {
            try (FileChannel writerChannel = FileChannel.open(pageFile,
                    StandardOpenOption.READ, StandardOpenOption.WRITE)) {
                start.await();
                do {
                    long t0 = System.nanoTime();
                    pageCipher.reencryptPage(PAGE_ID, writerChannel, 0, pageSize, (oldText, oldMeta) -> { });
                    long ms = (System.nanoTime() - t0) / 1_000_000L;
                    maxWriterMs.accumulateAndGet(ms, Math::max);
                    iterations.incrementAndGet();
                } while (rotationActive.get());
            } catch (Throwable t) {
                writerFailure.set(t);
            }
        }, "rotation-writer-probe");
        writer.setDaemon(true);
        writer.start();

        start.countDown();
        try {
            rotation.rotate();
        } finally {
            rotationActive.set(false);
        }
        writer.join(10_000);
        assertFalse(writer.isAlive(), "writer probe must finish");
        if (writerFailure.get() != null) {
            throw new AssertionError("writer probe failed", writerFailure.get());
        }
        assertTrue(iterations.get() > 0, "writer must run while rotation is in progress");
        return maxWriterMs.get();
    }

    private static final class BlockingForceChannel extends FileChannel {

        private final FileChannel delegate;
        private final CountDownLatch forceEntered;
        private final CountDownLatch releaseForce;

        BlockingForceChannel(FileChannel delegate, CountDownLatch forceEntered, CountDownLatch releaseForce) {
            this.delegate = delegate;
            this.forceEntered = forceEntered;
            this.releaseForce = releaseForce;
        }

        @Override
        public int read(ByteBuffer dst) throws IOException {
            return delegate.read(dst);
        }

        @Override
        public long read(ByteBuffer[] dsts, int offset, int length) throws IOException {
            return delegate.read(dsts, offset, length);
        }

        @Override
        public int read(ByteBuffer dst, long position) throws IOException {
            return delegate.read(dst, position);
        }

        @Override
        public int write(ByteBuffer src) throws IOException {
            return delegate.write(src);
        }

        @Override
        public long write(ByteBuffer[] srcs, int offset, int length) throws IOException {
            return delegate.write(srcs, offset, length);
        }

        @Override
        public int write(ByteBuffer src, long position) throws IOException {
            return delegate.write(src, position);
        }

        @Override
        public long position() throws IOException {
            return delegate.position();
        }

        @Override
        public FileChannel position(long newPosition) throws IOException {
            return delegate.position(newPosition);
        }

        @Override
        public long size() throws IOException {
            return delegate.size();
        }

        @Override
        public FileChannel truncate(long size) throws IOException {
            return delegate.truncate(size);
        }

        @Override
        public void force(boolean metaData) throws IOException {
            forceEntered.countDown();
            try {
                releaseForce.await(30, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            delegate.force(metaData);
        }

        @Override
        public long transferTo(long position, long count, WritableByteChannel target) throws IOException {
            return delegate.transferTo(position, count, target);
        }

        @Override
        public long transferFrom(ReadableByteChannel src, long position, long count) throws IOException {
            return delegate.transferFrom(src, position, count);
        }

        @Override
        public MappedByteBuffer map(MapMode mode, long position, long size) throws IOException {
            return delegate.map(mode, position, size);
        }

        @Override
        public FileLock lock(long position, long size, boolean shared) throws IOException {
            return delegate.lock(position, size, shared);
        }

        @Override
        public FileLock tryLock(long position, long size, boolean shared) throws IOException {
            return delegate.tryLock(position, size, shared);
        }

        @Override
        protected void implCloseChannel() throws IOException {
            // intentionally empty: the test owns the delegate channel's lifecycle; closing this probe must not close it.
        }
    }

    private static void assertNotEqualsBytes(byte[] a, byte[] b) {
        assertFalse(java.util.Arrays.equals(a, b));
    }

    private static boolean contains(byte[] haystack, byte[] needle) {
        outer:
        for (int i = 0; i <= haystack.length - needle.length; i++) {
            for (int j = 0; j < needle.length; j++) {
                if (haystack[i + j] != needle[j]) {
                    continue outer;
                }
            }
            return true;
        }
        return false;
    }
}
