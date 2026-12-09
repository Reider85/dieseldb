package diesel.security.tde;

import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.util.LinkedHashMap;
import java.util.Map;

import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;

/** Per-tablespace encryption policy persisted in DIESEL_ENCRYPTION (prompt4 #125). */
public final class EncryptionPolicy {

    public static final String TABLE = "DIESEL_ENCRYPTION";
    public static final String ID_COLUMN = "ID";
    public static final String NAME_COLUMN = "NAME";
    public static final String DIRECTORY_COLUMN = "DIRECTORY_PATH";
    public static final String ALGORITHM_COLUMN = "ALGORITHM";
    public static final String ENABLED_COLUMN = "ENABLED";

    public static final String ALGORITHM_AES_GCM = "AES-256-GCM";
    public static final String ALGORITHM_NONE = "NONE";
    public static final String DEFAULT_NAME = "default";

    private final long id;
    private final String name;
    private final String directoryPath;
    private final String algorithm;
    private final boolean enabled;

    public EncryptionPolicy(long id, String name, String directoryPath, String algorithm, boolean enabled) {
        if (name == null || name.isBlank()) {
            throw new IllegalArgumentException("tablespace name must not be blank");
        }
        this.id = id;
        this.name = name;
        this.directoryPath = directoryPath == null || directoryPath.isBlank() ? "data/tablespaces/" + name : directoryPath;
        this.algorithm = algorithm == null || algorithm.isBlank() ? ALGORITHM_NONE : algorithm.toUpperCase(java.util.Locale.ROOT);
        this.enabled = enabled && ALGORITHM_AES_GCM.equals(this.algorithm);
    }

    public long id() { return id; }
    public String name() { return name; }
    public String directoryPath() { return directoryPath; }
    public String algorithm() { return algorithm; }
    public boolean enabled() { return enabled; }

    public byte[] deriveKey(byte[] masterKey) throws GeneralSecurityException {
        if (masterKey == null) {
            throw new IllegalArgumentException("master key required for an encrypted tablespace");
        }
        Mac mac = Mac.getInstance("HmacSHA256");
        mac.init(new SecretKeySpec(masterKey, "HmacSHA256"));
        return mac.doFinal((name + "|" + id + "|diesel-tablespace-v1").getBytes(StandardCharsets.UTF_8));
    }

    public RotatingTdeCipher createCipher(byte[] masterKey, byte[] previousMasterKey) {
        if (!enabled) {
            return null;
        }
        try {
            TdeCipher current = new TdeCipher(deriveKey(masterKey));
            TdeCipher previous = null;
            if (previousMasterKey != null) {
                previous = new TdeCipher(deriveKey(previousMasterKey));
            }
            return new RotatingTdeCipher(current, previous);
        } catch (GeneralSecurityException e) {
            throw new IllegalStateException("Cannot derive tablespace key for " + name, e);
        }
    }

    public Map<String, Object> toRow() {
        Map<String, Object> row = new LinkedHashMap<>();
        row.put(ID_COLUMN, Long.toString(id));
        row.put(NAME_COLUMN, name);
        row.put(DIRECTORY_COLUMN, directoryPath);
        row.put(ALGORITHM_COLUMN, algorithm);
        row.put(ENABLED_COLUMN, Boolean.toString(enabled));
        return row;
    }

    public static EncryptionPolicy fromRow(Map<String, Object> row) {
        long id = Long.parseLong(String.valueOf(row.get(ID_COLUMN)));
        String name = String.valueOf(row.get(NAME_COLUMN));
        String path = String.valueOf(row.get(DIRECTORY_COLUMN));
        String algorithm = String.valueOf(row.get(ALGORITHM_COLUMN));
        boolean enabled = Boolean.parseBoolean(String.valueOf(row.get(ENABLED_COLUMN)));
        return new EncryptionPolicy(id, name, path, algorithm, enabled);
    }
}
