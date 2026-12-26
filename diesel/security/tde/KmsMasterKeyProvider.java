package diesel.security.tde;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.security.SecureRandom;
import java.util.Base64;
import java.util.List;

/**
 * External-KMS master key provider (prompt4 #124). The plaintext data key is
 * cached in memory; the KMS-encrypted blob (current and, during rotation, the
 * previous one) is persisted in a small state file so the engine can decrypt
 * it with KMS after a restart.
 */
public final class KmsMasterKeyProvider implements RotatableMasterKeyProvider {

    private static final String MAGIC = "DKMS1";
    private static final byte[] NO_PREVIOUS = new byte[0];

    private final KmsTransport transport;
    private final String keyId;
    private final Path stateFile;

    private byte[] currentKey;
    private byte[] previousKey;
    private byte[] currentBlob;
    private byte[] previousBlob;

    private KmsMasterKeyProvider(KmsTransport transport, String keyId, Path stateFile) {
        this.transport = transport;
        this.keyId = keyId;
        this.stateFile = stateFile;
    }

    /** Opens existing KMS state or generates the first data key. */
    public static KmsMasterKeyProvider openOrCreate(KmsTransport transport, String keyId, Path stateFile)
            throws IOException {
        if (keyId == null || keyId.isEmpty()) {
            throw new IOException("tde.kms.key.id is required when tde.key.provider=kms");
        }
        KmsMasterKeyProvider provider = new KmsMasterKeyProvider(transport, keyId, stateFile);
        if (Files.exists(stateFile)) {
            provider.load();
            provider.currentKey = transport.decryptDataKey(keyId, provider.currentBlob);
        } else {
            KmsTransport.DataKey dataKey = transport.generateDataKey(keyId);
            provider.currentBlob = dataKey.getEncryptedBlob();
            provider.previousBlob = NO_PREVIOUS;
            provider.currentKey = dataKey.getPlaintext();
            provider.save();
        }
        return provider;
    }

    /** Constructor for tests and custom transports; keys are loaded lazily. */
    public static KmsMasterKeyProvider open(KmsTransport transport, String keyId, Path stateFile) throws IOException {
        KmsMasterKeyProvider provider = new KmsMasterKeyProvider(transport, keyId, stateFile);
        provider.load();
        provider.currentKey = transport.decryptDataKey(keyId, provider.currentBlob);
        return provider;
    }

    @Override
    public synchronized byte[] getMasterKey() {
        return currentKey.clone();
    }

    @Override
    @SuppressWarnings("java:S1168") // null = no rotation pending (RotatableMasterKeyProvider contract)
    public synchronized byte[] getPreviousMasterKey() throws IOException {
        if (previousBlob == null || previousBlob.length == 0) {
            return null;
        }
        if (previousKey == null) {
            previousKey = transport.decryptDataKey(keyId, previousBlob);
        }
        return previousKey.clone();
    }

    @Override
    public synchronized byte[] generateMasterKey() throws IOException {
        KmsTransport.DataKey dataKey = transport.generateDataKey(keyId);
        byte[] oldBlob = currentBlob;
        byte[] oldKey = currentKey;
        currentBlob = dataKey.getEncryptedBlob();
        currentKey = dataKey.getPlaintext();
        previousBlob = oldBlob;
        previousKey = oldKey;
        save();
        return currentKey.clone();
    }

    @Override
    public synchronized void commitRotation() throws IOException {
        previousBlob = NO_PREVIOUS;
        previousKey = null;
        save();
    }

    /** Creates a fresh 32-byte key locally (useful for tests and offline setup). */
    public static byte[] randomKey() {
        byte[] key = new byte[32];
        new SecureRandom().nextBytes(key);
        return key;
    }

    private void load() throws IOException {
        List<String> lines = Files.readAllLines(stateFile, StandardCharsets.US_ASCII);
        if (lines.size() < 2 || !MAGIC.equals(lines.get(0).trim())) {
            throw new IOException("Invalid KMS master key state file: " + stateFile);
        }
        currentBlob = decodeLine(lines.get(1));
        previousBlob = lines.size() > 2 ? decodeLine(lines.get(2)) : NO_PREVIOUS;
        if (currentBlob.length == 0) {
            throw new IOException("KMS state file has no current key blob: " + stateFile);
        }
    }

    private static byte[] decodeLine(String line) throws IOException {
        String value = line.contains("=") ? line.substring(line.indexOf('=') + 1).trim() : line.trim();
        if (value.equals("-") || value.isEmpty()) {
            return NO_PREVIOUS;
        }
        try {
            return Base64.getDecoder().decode(value);
        } catch (IllegalArgumentException e) {
            throw new IOException("Invalid base64 in KMS state file", e);
        }
    }

    private void save() throws IOException {
        StringBuilder out = new StringBuilder(MAGIC).append('\n');
        out.append("current=").append(Base64.getEncoder().encodeToString(currentBlob)).append('\n');
        out.append("previous=").append(previousBlob == null || previousBlob.length == 0
                ? "-" : Base64.getEncoder().encodeToString(previousBlob)).append('\n');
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
}
