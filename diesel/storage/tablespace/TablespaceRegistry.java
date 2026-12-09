package diesel.storage.tablespace;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

import diesel.ConfigLoader;
import diesel.security.tde.EncryptionPolicy;
import diesel.security.tde.EncryptionPolicyRegistry;
import diesel.security.tde.RotatingTdeCipher;
import diesel.storage.page.PageManager;

/** Registry of real, optionally encrypted tablespaces (prompt4 #125). */
public class TablespaceRegistry {

    private final Map<String, Tablespace> tablespaces = new LinkedHashMap<>();
    private final Map<Long, Tablespace> byId = new LinkedHashMap<>();
    private final EncryptionPolicyRegistry policyRegistry = new EncryptionPolicyRegistry();
    private final Path defaultTablespacePath;
    private final long maxFileSizeBytes;
    private final AtomicInteger nextId = new AtomicInteger(1);
    private byte[] masterKey;
    private byte[] previousMasterKey;

    public TablespaceRegistry(Path defaultTablespacePath, long maxFileSizeBytes) {
        this(defaultTablespacePath, maxFileSizeBytes, null, null);
    }

    public TablespaceRegistry(Path defaultTablespacePath, long maxFileSizeBytes,
                              byte[] masterKey, byte[] previousMasterKey) {
        this.defaultTablespacePath = defaultTablespacePath;
        this.maxFileSizeBytes = maxFileSizeBytes;
        this.masterKey = masterKey == null ? null : masterKey.clone();
        this.previousMasterKey = previousMasterKey == null ? null : previousMasterKey.clone();
        boolean enabled = masterKey != null && ConfigLoader.getTablespaceDefaultEncryption();
        EncryptionPolicy policy = new EncryptionPolicy(0, EncryptionPolicy.DEFAULT_NAME,
                defaultTablespacePath.toString(),
                enabled ? EncryptionPolicy.ALGORITHM_AES_GCM : EncryptionPolicy.ALGORITHM_NONE, enabled);
        Tablespace defaultTs = new Tablespace(policy, maxFileSizeBytes, policy.createCipher(masterKey, previousMasterKey));
        tablespaces.put(EncryptionPolicy.DEFAULT_NAME, defaultTs);
        byId.put(0L, defaultTs);
        policyRegistry.register(policy);
    }

    public Tablespace getDefaultTablespace() {
        return tablespaces.get(EncryptionPolicy.DEFAULT_NAME);
    }

    public Tablespace getTablespace(String name) {
        Tablespace tablespace = tablespaces.get(name == null ? null : name.toLowerCase(Locale.ROOT));
        if (tablespace == null) {
            throw new IllegalArgumentException("Unknown tablespace: " + name);
        }
        return tablespace;
    }

    public Tablespace getTablespace(long id) {
        Tablespace tablespace = byId.get(id);
        if (tablespace == null) {
            throw new IllegalArgumentException("Unknown tablespace id: " + id);
        }
        return tablespace;
    }

    public EncryptionPolicyRegistry policyRegistry() {
        return policyRegistry;
    }

    public void createTablespace(String name, Path path, long maxFileSizeBytes) {
        createTablespace(name, path, maxFileSizeBytes,
                ConfigLoader.getTablespaceDefaultEncryption() && masterKey != null
                        ? EncryptionPolicy.ALGORITHM_AES_GCM : EncryptionPolicy.ALGORITHM_NONE);
    }

    public synchronized void createTablespace(String name, Path path, long maxFileSizeBytes, String algorithm) {
        String key = name == null ? null : name.toLowerCase(Locale.ROOT);
        if (key == null || key.isBlank()) {
            throw new IllegalArgumentException("tablespace name must not be blank");
        }
        if (tablespaces.containsKey(key)) {
            throw new IllegalArgumentException("Tablespace already exists: " + name);
        }
        long id = nextId.getAndIncrement();
        boolean enabled = masterKey != null && EncryptionPolicy.ALGORITHM_AES_GCM.equalsIgnoreCase(algorithm);
        EncryptionPolicy policy = new EncryptionPolicy(id, name, path.toString(), algorithm, enabled);
        Tablespace tablespace = new Tablespace(policy, maxFileSizeBytes, policy.createCipher(masterKey, previousMasterKey));
        tablespaces.put(key, tablespace);
        byId.put(id, tablespace);
        policyRegistry.register(policy);
    }

    public synchronized void applyPolicy(EncryptionPolicy policy) {
        if (policy == null) {
            return;
        }
        Tablespace existing = byId.get(policy.id());
        if (existing != null) {
            tablespaces.remove(existing.getName().toLowerCase(Locale.ROOT));
            byId.remove(policy.id());
        }
        Tablespace tablespace = new Tablespace(policy, maxFileSizeBytes,
                policy.createCipher(masterKey, previousMasterKey));
        tablespaces.put(policy.name().toLowerCase(Locale.ROOT), tablespace);
        byId.put(policy.id(), tablespace);
        policyRegistry.register(policy);
        if (policy.id() >= nextId.get()) {
            nextId.set((int) (policy.id() + 1));
        }
    }

    public synchronized void updateMasterKeys(byte[] current, byte[] previous) {
        this.masterKey = current == null ? null : current.clone();
        this.previousMasterKey = previous == null ? null : previous.clone();
        for (EncryptionPolicy policy : policyRegistry.all()) {
            Tablespace tablespace = byId.get(policy.id());
            if (tablespace != null) {
                tablespace.setCipher(policy.createCipher(masterKey, previousMasterKey));
            }
        }
    }

    public synchronized void removeTablespace(String name) {
        Tablespace removed = tablespaces.remove(name == null ? null : name.toLowerCase(Locale.ROOT));
        if (removed != null) {
            byId.remove(removed.getId());
            policyRegistry.remove(name);
        }
    }

    public synchronized List<String> listTablespaces() {
        return new ArrayList<>(tablespaces.keySet());
    }

    public synchronized List<EncryptionPolicy> policies() {
        return policyRegistry.all();
    }

    public Path getDefaultTablespacePath() {
        return defaultTablespacePath;
    }

    public long getMaxFileSizeBytes() {
        return maxFileSizeBytes;
    }

    public synchronized void flush() throws IOException {
        for (Tablespace tablespace : tablespaces.values()) {
            tablespace.flush();
        }
    }

    public synchronized void close() throws IOException {
        for (Tablespace tablespace : tablespaces.values()) {
            tablespace.close();
        }
    }

    public static long defaultMaxFileSizeBytes() {
        long mb = ConfigLoader.getTablespaceFileMaxSizeMB(64L);
        return mb * 1024L * 1024L;
    }
}
