package diesel.security.tde;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.security.SecureRandom;
import java.util.List;

/**
 * HashiCorp Vault KV master-key provider (prompt4 #124). Each rotation writes a
 * new KV version; the previous version remains readable until
 * {@link #commitRotation()} so partially re-encrypted databases can reopen.
 */
public final class VaultMasterKeyProvider implements RotatableMasterKeyProvider {

    private static final String MAGIC = "DKVS1";

    private final VaultTransport transport;
    private final String path;
    private final String field;
    private final Path stateFile;

    private int currentVersion;
    private int previousVersion;
    private byte[] currentKey;

    private VaultMasterKeyProvider(VaultTransport transport, String path, String field, Path stateFile) {
        this.transport = transport;
        this.path = path;
        this.field = field;
        this.stateFile = stateFile;
    }

    /** Opens existing state or creates the first key in Vault. */
    public static VaultMasterKeyProvider openOrCreate(VaultTransport transport, String path, String field,
                                                      Path stateFile) throws IOException {
        VaultMasterKeyProvider provider = new VaultMasterKeyProvider(transport, path, field, stateFile);
        if (Files.exists(stateFile)) {
            provider.load();
            provider.currentKey = transport.read(path, provider.currentVersion, field).getKey();
        } else {
            byte[] key = randomKey();
            provider.currentVersion = transport.write(path, field, key);
            provider.previousVersion = 0;
            provider.currentKey = key;
            provider.save();
        }
        return provider;
    }

    /** Opens an existing Vault state file without writing a new version. */
    public static VaultMasterKeyProvider open(VaultTransport transport, String path, String field, Path stateFile)
            throws IOException {
        VaultMasterKeyProvider provider = new VaultMasterKeyProvider(transport, path, field, stateFile);
        provider.load();
        provider.currentKey = transport.read(path, provider.currentVersion, field).getKey();
        return provider;
    }

    @Override
    public synchronized byte[] getMasterKey() {
        return currentKey.clone();
    }

    @Override
    @SuppressWarnings("java:S1168") // null = no rotation pending (RotatableMasterKeyProvider contract)
    public synchronized byte[] getPreviousMasterKey() throws IOException {
        if (previousVersion <= 0) {
            return null;
        }
        return transport.read(path, previousVersion, field).getKey();
    }

    @Override
    public synchronized byte[] generateMasterKey() throws IOException {
        byte[] newKey = randomKey();
        int version = transport.write(path, field, newKey);
        previousVersion = currentVersion;
        currentVersion = version;
        currentKey = newKey;
        save();
        return newKey.clone();
    }

    @Override
    public synchronized void commitRotation() throws IOException {
        previousVersion = 0;
        save();
    }

    /** Creates a fresh 32-byte key. */
    public static byte[] randomKey() {
        byte[] key = new byte[32];
        new SecureRandom().nextBytes(key);
        return key;
    }

    private void load() throws IOException {
        List<String> lines = Files.readAllLines(stateFile, StandardCharsets.US_ASCII);
        if (lines.size() < 2 || !MAGIC.equals(lines.get(0).trim())) {
            throw new IOException("Invalid Vault master key state file: " + stateFile);
        }
        currentVersion = Integer.parseInt(value(lines.get(1)));
        previousVersion = lines.size() > 2 ? Integer.parseInt(value(lines.get(2))) : 0;
        if (currentVersion <= 0) {
            throw new IOException("Vault state file has no current version: " + stateFile);
        }
    }

    private void save() throws IOException {
        StringBuilder out = new StringBuilder(MAGIC).append('\n');
        out.append("current=").append(currentVersion).append('\n');
        out.append("previous=").append(previousVersion).append('\n');
        Path parent = stateFile.toAbsolutePath().getParent();
        if (parent != null) {
            Files.createDirectories(parent);
        }
        Path tmp = stateFile.resolveSibling(stateFile.getFileName().toString() + ".tmp");
        Files.write(tmp, out.toString().getBytes(StandardCharsets.US_ASCII),
                StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING, StandardOpenOption.WRITE);
        try {
            Files.move(tmp, stateFile, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
        } catch (IOException atomicUnsupported) {
            Files.move(tmp, stateFile, StandardCopyOption.REPLACE_EXISTING);
        }
    }

    private static String value(String line) throws IOException {
        if (!line.contains("=")) {
            throw new IOException("Malformed Vault state line: " + line);
        }
        return line.substring(line.indexOf('=') + 1).trim();
    }
}
