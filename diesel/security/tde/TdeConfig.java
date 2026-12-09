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
