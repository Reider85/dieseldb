package diesel.storage.tablespace;

import java.io.IOException;
import java.io.RandomAccessFile;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Path;

import diesel.security.tde.RotatingTdeCipher;
import diesel.storage.page.PageCipher;
import diesel.storage.page.PageId;
import diesel.storage.page.PageManager;

/** One tablespace data file with optional AES-GCM page encryption. */
public class TablespaceFile {
    private final Path filePath;
    private final long maxFileSizeBytes;
    private final long tablespaceId;
    private final long fileId;
    private final FileChannel channel;
    private final RandomAccessFile randomAccessFile;
    private final PageCipher cipher;

    public TablespaceFile(Path filePath, long maxFileSizeBytes) throws IOException {
        this(0, 0, filePath, maxFileSizeBytes, null);
    }

    public TablespaceFile(long tablespaceId, long fileId, Path filePath, long maxFileSizeBytes,
                          RotatingTdeCipher cipher) throws IOException {
        this.filePath = filePath;
        this.maxFileSizeBytes = maxFileSizeBytes;
        this.tablespaceId = tablespaceId;
        this.fileId = fileId;
        Path parent = filePath.getParent();
        if (parent != null) {
            parent.toFile().mkdirs();
        }
        this.randomAccessFile = new RandomAccessFile(filePath.toFile(), "rw");
        this.channel = randomAccessFile.getChannel();
        this.cipher = cipher == null ? null : new PageCipher(filePath, cipher);
    }

    public synchronized void writePage(int pageNumber, ByteBuffer pageData) throws IOException {
        long position = (long) pageNumber * PageManager.PAGE_SIZE;
        if (position + PageManager.PAGE_SIZE > maxFileSizeBytes) {
            throw new IOException("File size limit exceeded: " + maxFileSizeBytes + " bytes");
        }
        ByteBuffer out = cipher == null
                ? pageData
                : cipher.encrypt(new PageId(tablespaceId, fileId, pageNumber), pageData);
        channel.position(position);
        while (out.hasRemaining()) {
            channel.write(out);
        }
    }

    public synchronized void readPage(int pageNumber, ByteBuffer pageData) throws IOException {
        long position = (long) pageNumber * PageManager.PAGE_SIZE;
        ByteBuffer raw = ByteBuffer.allocate(PageManager.PAGE_SIZE);
        channel.position(position);
        while (raw.hasRemaining()) {
            int read = channel.read(raw);
            if (read < 0) {
                throw new IOException("Truncated tablespace page " + pageNumber + " in " + filePath);
            }
        }
        raw.flip();
        ByteBuffer plain = cipher == null
                ? raw
                : cipher.decrypt(new PageId(tablespaceId, fileId, pageNumber), raw);
        pageData.put(plain.duplicate());
    }

    public long getSize() throws IOException {
        return randomAccessFile.length();
    }

    public long getMaxSize() {
        return maxFileSizeBytes;
    }

    public boolean isFull() throws IOException {
        return getSize() >= maxFileSizeBytes;
    }

    public Path getFilePath() {
        return filePath;
    }

    public synchronized void close() throws IOException {
        try {
            if (channel != null) {
                channel.close();
            }
        } finally {
            try {
                if (randomAccessFile != null) {
                    randomAccessFile.close();
                }
            } finally {
                if (cipher != null) {
                    cipher.close();
                }
            }
        }
    }

    public synchronized void flush() throws IOException {
        if (channel != null) {
            channel.force(true);
        }
    }
}
