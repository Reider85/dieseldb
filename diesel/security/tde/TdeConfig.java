package diesel.security.tde;

import java.io.File;
import java.io.FileInputStream;
import java.io.IOException;
import java.util.Properties;

import diesel.ErrorMessages;

/**
 * Configuration for transparent data-at-rest encryption (prompt4 #123).
 *
 * <p>Resolution order for every key: system property → {@code config.properties}
 * → default. The passphrase can also come from {@code DIESEL_TDE_PASSPHRASE},
 * which takes precedence over the config file but not over a system property.
 */
public final class TdeConfig {

    public static final String ENABLED_KEY = "tde.enabled";
    public static final String KEY_FILE_KEY = "tde.key.file";
    public static final String PASSPHRASE_KEY = "tde.passphrase";
    public static final String PASSPHRASE_ENV = "DIESEL_TDE_PASSPHRASE";
    public static final String DEFAULT_KEY_FILE = "data/master.key";

    public static final String KEY_PROVIDER_KEY = "tde.key.provider";
    public static final String DEFAULT_KEY_PROVIDER = "file";

    public static final String KMS_ENDPOINT_KEY = "tde.kms.endpoint";
    public static final String KMS_REGION_KEY = "tde.kms.region";
    public static final String KMS_KEY_ID_KEY = "tde.kms.key.id";
    public static final String DEFAULT_KMS_REGION = "us-east-1";

    public static final String VAULT_ADDR_KEY = "tde.vault.addr";
    public static final String VAULT_PATH_KEY = "tde.vault.path";
    public static final String VAULT_TOKEN_KEY = "tde.vault.token";
    public static final String VAULT_FIELD_KEY = "tde.vault.field";
    public static final String DEFAULT_VAULT_PATH = "secret/data/diesel/master-key";
    public static final String DEFAULT_VAULT_FIELD = "key";

    public static final String ROTATION_ENABLED_KEY = "tde.key.rotation.enabled";
    public static final String ROTATION_INTERVAL_DAYS_KEY = "tde.key.rotation.interval.days";
    public static final long DEFAULT_ROTATION_INTERVAL_DAYS = 90;

    private static final Properties FILE_PROPS = loadProps();

    private TdeConfig() {
        throw new AssertionError("No instances");
    }

    public static boolean isEnabled() {
        String raw = System.getProperty(ENABLED_KEY);
        if (raw == null) {
            raw = FILE_PROPS.getProperty(ENABLED_KEY, "false");
        }
        return Boolean.parseBoolean(raw.trim());
    }

    public static String getKeyFile() {
        String raw = System.getProperty(KEY_FILE_KEY);
        if (raw == null || raw.trim().isEmpty()) {
            raw = FILE_PROPS.getProperty(KEY_FILE_KEY, DEFAULT_KEY_FILE);
        }
        return raw.trim();
    }

    public static String getPassphrase() {
        String raw = System.getProperty(PASSPHRASE_KEY);
        if (raw == null || raw.isEmpty()) {
            raw = System.getenv(PASSPHRASE_ENV);
        }
        if (raw == null || raw.isEmpty()) {
            raw = FILE_PROPS.getProperty(PASSPHRASE_KEY);
        }
        return raw == null || raw.isEmpty() ? null : raw;
    }

    public static String getKeyProvider() {
        String raw = System.getProperty(KEY_PROVIDER_KEY);
        if (raw == null || raw.trim().isEmpty()) {
            raw = FILE_PROPS.getProperty(KEY_PROVIDER_KEY, DEFAULT_KEY_PROVIDER);
        }
        return raw.trim().toLowerCase(java.util.Locale.ROOT);
    }

    public static String getKmsEndpoint() {
        String raw = System.getProperty(KMS_ENDPOINT_KEY);
        if (raw == null || raw.trim().isEmpty()) {
            raw = FILE_PROPS.getProperty(KMS_ENDPOINT_KEY);
        }
        return raw == null ? null : raw.trim();
    }

    public static String getKmsRegion() {
        String raw = System.getProperty(KMS_REGION_KEY);
        if (raw == null || raw.trim().isEmpty()) {
            raw = FILE_PROPS.getProperty(KMS_REGION_KEY, DEFAULT_KMS_REGION);
        }
        return raw.trim();
    }

    public static String getKmsKeyId() {
        String raw = System.getProperty(KMS_KEY_ID_KEY);
        if (raw == null || raw.trim().isEmpty()) {
            raw = FILE_PROPS.getProperty(KMS_KEY_ID_KEY);
        }
        return raw == null || raw.trim().isEmpty() ? null : raw.trim();
    }

    public static String getVaultAddr() {
        String raw = System.getProperty(VAULT_ADDR_KEY);
        if (raw == null || raw.trim().isEmpty()) {
            raw = FILE_PROPS.getProperty(VAULT_ADDR_KEY);
        }
        return raw == null ? null : raw.trim();
    }

    public static String getVaultPath() {
        String raw = System.getProperty(VAULT_PATH_KEY);
        if (raw == null || raw.trim().isEmpty()) {
            raw = FILE_PROPS.getProperty(VAULT_PATH_KEY, DEFAULT_VAULT_PATH);
        }
        return raw.trim();
    }

    public static String getVaultToken() {
        String raw = System.getProperty(VAULT_TOKEN_KEY);
        if (raw == null || raw.trim().isEmpty()) {
            raw = FILE_PROPS.getProperty(VAULT_TOKEN_KEY);
        }
        return raw == null ? null : raw.trim();
    }

    public static String getVaultField() {
        String raw = System.getProperty(VAULT_FIELD_KEY);
        if (raw == null || raw.trim().isEmpty()) {
            raw = FILE_PROPS.getProperty(VAULT_FIELD_KEY, DEFAULT_VAULT_FIELD);
        }
        return raw.trim();
    }

    public static boolean isRotationEnabled() {
        String raw = System.getProperty(ROTATION_ENABLED_KEY);
        if (raw == null) {
            raw = FILE_PROPS.getProperty(ROTATION_ENABLED_KEY, "false");
        }
        return Boolean.parseBoolean(raw.trim());
    }

    public static long getRotationIntervalDays() {
        String raw = System.getProperty(ROTATION_INTERVAL_DAYS_KEY);
        if (raw == null || raw.trim().isEmpty()) {
            raw = FILE_PROPS.getProperty(ROTATION_INTERVAL_DAYS_KEY);
        }
        if (raw == null || raw.trim().isEmpty()) {
            return DEFAULT_ROTATION_INTERVAL_DAYS;
        }
        try {
            long days = Long.parseLong(raw.trim());
            return days > 0 ? days : DEFAULT_ROTATION_INTERVAL_DAYS;
        } catch (NumberFormatException e) {
            return DEFAULT_ROTATION_INTERVAL_DAYS;
        }
    }

    private static Properties loadProps() {
        Properties props = new Properties();
        File configFile = new File(ErrorMessages.CONFIG_FILE);
        if (configFile.exists()) {
            try (FileInputStream in = new FileInputStream(configFile)) {
                props.load(in);
            } catch (IOException ignored) {
                // Missing or unreadable config leaves the TDE feature disabled.
            }
        }
        return props;
    }
}
