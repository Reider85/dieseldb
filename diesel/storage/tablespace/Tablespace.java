package diesel.storage.tablespace;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.concurrent.atomic.AtomicInteger;

import diesel.DieselIOException;
import diesel.security.tde.EncryptionPolicy;
import diesel.security.tde.RotatingTdeCipher;
import diesel.storage.page.PageManager;

/** A directory-backed tablespace with optional per-tablespace page encryption. */
public class Tablespace {
    private static final Pattern FILE_PATTERN = Pattern.compile("file-(\\d{3,})\\.dat");

    private final EncryptionPolicy policy;
    private final Path directoryPath;
    private final long maxFileSizeBytes;
    private final List<TablespaceFile> files = new ArrayList<>();
    private final AtomicInteger nextFileId = new AtomicInteger(1);
    private RotatingTdeCipher cipher;

    public Tablespace(Path directoryPath, long maxFileSizeBytes) {
        this(new EncryptionPolicy(0, EncryptionPolicy.DEFAULT_NAME, directoryPath.toString(),
                EncryptionPolicy.ALGORITHM_NONE, false), maxFileSizeBytes, null);
    }

    public Tablespace(EncryptionPolicy policy, long maxFileSizeBytes, RotatingTdeCipher cipher) {
        this.policy = policy;
        this.directoryPath = Path.of(policy.directoryPath());
        this.maxFileSizeBytes = maxFileSizeBytes;
        this.cipher = cipher;
        if (!Files.exists(directoryPath)) {
            try {
                Files.createDirectories(directoryPath);
            } catch (IOException e) {
                throw new DieselIOException("Failed to create tablespace directory: " + directoryPath, e);
            }
        }
        rehydrateFiles();
    }

    private void rehydrateFiles() {
        try (java.util.stream.Stream<Path> paths = Files.list(directoryPath)) {
            List<Path> existing = new ArrayList<>();
            for (Path path : (Iterable<Path>) paths.filter(p -> FILE_PATTERN.matcher(p.getFileName().toString()).matches())::iterator) {
                existing.add(path);
            }
            existing.sort(java.util.Comparator.comparing(p -> p.getFileName().toString()));
            for (Path path : existing) {
                Matcher matcher = FILE_PATTERN.matcher(path.getFileName().toString());
                if (matcher.matches()) {
                    int id = Integer.parseInt(matcher.group(1));
                    files.add(new TablespaceFile(getId(), id, path, maxFileSizeBytes, cipher));
                    nextFileId.accumulateAndGet(id + 1, Math::max);
                }
            }
        } catch (IOException ignored) {
            // intentionally empty: missing or unreadable directory means no files to rehydrate
        }
    }

    public synchronized void writePage(int pageNumber, ByteBuffer pageData) throws IOException {
        int fileId = getFileIdForPage(pageNumber);
        TablespaceFile file = getFile(fileId);
        int offsetInFile = pageNumber % (int) (maxFileSizeBytes / PageManager.PAGE_SIZE);
        file.writePage(offsetInFile, pageData);
    }

    public synchronized void readPage(int pageNumber, ByteBuffer pageData) throws IOException {
        int fileId = getFileIdForPage(pageNumber);
        TablespaceFile file = getFile(fileId);
        int offsetInFile = pageNumber % (int) (maxFileSizeBytes / PageManager.PAGE_SIZE);
        file.readPage(offsetInFile, pageData);
    }

    private int getFileIdForPage(int pageNumber) {
        int pagesPerFile = (int) (maxFileSizeBytes / PageManager.PAGE_SIZE);
        return pageNumber / pagesPerFile;
    }

    private synchronized TablespaceFile getFile(int fileId) throws IOException {
        while (files.size() <= fileId) {
            createNextFile();
        }
        return files.get(fileId);
    }

    private synchronized void createNextFile() throws IOException {
        int fileId = nextFileId.getAndIncrement();
        Path filePath = directoryPath.resolve(String.format("file-%03d.dat", fileId));
        files.add(new TablespaceFile(getId(), fileId, filePath, maxFileSizeBytes, cipher));
    }

    public String getName() {
        return policy.name();
    }

    public long getId() {
        return policy.id();
    }

    public EncryptionPolicy getPolicy() {
        return policy;
    }

    public RotatingTdeCipher getCipher() {
        return cipher;
    }

    public synchronized void setCipher(RotatingTdeCipher cipher) throws IllegalStateException {
        try {
            closeFiles();
        } catch (IOException e) {
            throw new IllegalStateException("Cannot reopen tablespace " + getName() + " for key rotation", e);
        }
        this.cipher = cipher;
        files.clear();
        rehydrateFiles();
    }

    public Path getDirectoryPath() {
        return directoryPath;
    }

    public Path getPageFile() {
        return directoryPath.resolve("pages.db");
    }

    public int getFileCount() {
        return files.size();
    }

    public long getTotalSize() throws IOException {
        long total = 0;
        for (TablespaceFile file : files) {
            total += file.getSize();
        }
        return total;
    }

    public synchronized void flush() throws IOException {
        for (TablespaceFile file : files) {
            file.flush();
        }
    }

    public synchronized void close() throws IOException {
        closeFiles();
    }

    private void closeFiles() throws IOException {
        for (TablespaceFile file : files) {
            file.close();
        }
        files.clear();
    }
}
