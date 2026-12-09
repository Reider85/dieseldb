package diesel.security.tde;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.security.GeneralSecurityException;
import java.security.SecureRandom;
import java.util.Arrays;
import javax.crypto.Cipher;
import javax.crypto.SecretKeyFactory;
import javax.crypto.spec.GCMParameterSpec;
import javax.crypto.spec.PBEKeySpec;
import javax.crypto.spec.SecretKeySpec;

/**
 * Passphrase-protected local master-key file (prompt4 #123).
 *
 * <p>File layout (84 bytes): {@code "DKM1"} | PBKDF2 iterations (int) |
 * salt (16) | IV (12) | AES-256-GCM(master key) + tag (48). The 32-byte
 * master key is encrypted under a key derived from the passphrase with
 * PBKDF2WithHmacSHA256, so a stolen key file alone does not reveal the key.
 */
public final class FileMasterKeyProvider implements MasterKeyProvider {

    private static final byte[] MAGIC = "DKM1".getBytes(StandardCharsets.US_ASCII);
    private static final int ITERATIONS = 120_000;
    private static final int SALT_LENGTH = 16;
    private static final int IV_LENGTH = TdeCipher.IV_LENGTH;
    private static final int TAG_LENGTH = TdeCipher.TAG_LENGTH;
    private static final int KEY_LENGTH = 32;
    private static final int FILE_LENGTH = MAGIC.length + 4 + SALT_LENGTH + IV_LENGTH + KEY_LENGTH + TAG_LENGTH;

    private final Path path;
    private final byte[] masterKey;

    private FileMasterKeyProvider(Path path, byte[] masterKey) {
        this.path = path;
        this.masterKey = masterKey.clone();
    }

    /** Creates a new key file; fails if it already exists. */
    public static FileMasterKeyProvider create(Path path, String passphrase) throws IOException {
        char[] chars = requirePassphrase(passphrase);
        try {
            SecureRandom random = new SecureRandom();
            byte[] salt = new byte[SALT_LENGTH];
            byte[] iv = new byte[IV_LENGTH];
            byte[] keyBytes = new byte[KEY_LENGTH];
            random.nextBytes(salt);
            random.nextBytes(iv);
            random.nextBytes(keyBytes);

            byte[] wrapped = wrap(keyBytes, chars, salt, iv);
            ByteBuffer out = ByteBuffer.allocate(FILE_LENGTH).order(ByteOrder.BIG_ENDIAN);
            out.put(MAGIC).putInt(ITERATIONS).put(salt).put(iv).put(wrapped);

            Path parent = path.toAbsolutePath().getParent();
            if (parent != null) {
                Files.createDirectories(parent);
            }
            Files.write(path, out.array(), StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE);
            restrictPermissions(path);
            return new FileMasterKeyProvider(path, keyBytes);
        } catch (GeneralSecurityException e) {
            throw new IOException("Failed to create master key file: " + e.getMessage(), e);
        } finally {
            Arrays.fill(chars, '\0');
        }
    }

    /** Loads an existing key file; a wrong passphrase or tampered file is rejected. */
    public static FileMasterKeyProvider open(Path path, String passphrase) throws IOException {
        char[] chars = requirePassphrase(passphrase);
        try {
            byte[] file = Files.readAllBytes(path);
            if (file.length != FILE_LENGTH) {
                throw new IOException("Invalid master key file length: " + file.length + " (expected " + FILE_LENGTH + ")");
            }
            ByteBuffer in = ByteBuffer.wrap(file).order(ByteOrder.BIG_ENDIAN);
            byte[] magic = new byte[MAGIC.length];
            in.get(magic);
            if (!Arrays.equals(magic, MAGIC)) {
                throw new IOException("Invalid master key file magic");
            }
            int iterations = in.getInt();
            if (iterations < 1_000 || iterations > 10_000_000) {
                throw new IOException("Invalid PBKDF2 iteration count in master key file: " + iterations);
            }
            byte[] salt = new byte[SALT_LENGTH];
            byte[] iv = new byte[IV_LENGTH];
            byte[] wrapped = new byte[KEY_LENGTH + TAG_LENGTH];
            in.get(salt).get(iv).get(wrapped);

            byte[] keyBytes = unwrap(wrapped, chars, salt, iv, iterations);
            return new FileMasterKeyProvider(path, keyBytes);
        } catch (GeneralSecurityException e) {
            throw new IOException("Invalid passphrase or corrupted master key file: " + path, e);
        } finally {
            Arrays.fill(chars, '\0');
        }
    }

    /** Opens the key file when present, otherwise creates it with a fresh random key. */
    public static FileMasterKeyProvider openOrCreate(Path path, String passphrase) throws IOException {
        if (Files.exists(path)) {
            return open(path, passphrase);
        }
        return create(path, passphrase);
    }

    @Override
    public byte[] getMasterKey() {
        return masterKey.clone();
    }

    /** Returns the key file path (for diagnostics). */
    public Path getPath() {
        return path;
    }

    private static byte[] wrap(byte[] keyBytes, char[] passphrase, byte[] salt, byte[] iv)
            throws GeneralSecurityException {
        Cipher cipher = Cipher.getInstance("AES/GCM/NoPadding");
        cipher.init(Cipher.ENCRYPT_MODE, deriveKek(passphrase, salt, ITERATIONS), new GCMParameterSpec(TAG_LENGTH * 8, iv));
        return cipher.doFinal(keyBytes);
    }

    private static byte[] unwrap(byte[] wrapped, char[] passphrase, byte[] salt, byte[] iv, int iterations)
            throws GeneralSecurityException {
        Cipher cipher = Cipher.getInstance("AES/GCM/NoPadding");
        cipher.init(Cipher.DECRYPT_MODE, deriveKek(passphrase, salt, iterations), new GCMParameterSpec(TAG_LENGTH * 8, iv));
        byte[] keyBytes = cipher.doFinal(wrapped);
        if (keyBytes.length != KEY_LENGTH) {
            throw new GeneralSecurityException("unexpected master key length: " + keyBytes.length);
        }
        return keyBytes;
    }

    private static SecretKeySpec deriveKek(char[] passphrase, byte[] salt, int iterations)
            throws GeneralSecurityException {
        PBEKeySpec spec = new PBEKeySpec(passphrase, salt, iterations, KEY_LENGTH * 8);
        try {
            return new SecretKeySpec(
                    SecretKeyFactory.getInstance("PBKDF2WithHmacSHA256").generateSecret(spec).getEncoded(), "AES");
        } finally {
            spec.clearPassword();
        }
    }

    private static char[] requirePassphrase(String passphrase) throws IOException {
        if (passphrase == null || passphrase.isEmpty()) {
            throw new IOException("TDE passphrase is required (set tde.passphrase or DIESEL_TDE_PASSPHRASE)");
        }
        return passphrase.toCharArray();
    }

    private static void restrictPermissions(Path path) {
        try {
            Files.setPosixFilePermissions(path, java.nio.file.attribute.PosixFilePermissions
                    .fromString("rw-------"));
        } catch (UnsupportedOperationException | IOException ignored) {
            // Windows and filesystems without POSIX attributes keep the default permissions.
        }
    }
}
