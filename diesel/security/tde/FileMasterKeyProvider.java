package diesel.security.tde;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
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
 * Passphrase-protected local master-key file.
 *
 * <p>Original layout (84 bytes, prompt4 #123): {@code "DKM1"} | PBKDF2 iterations
 * (int) | salt (16) | IV (12) | AES-256-GCM(master key) + tag (48).
 *
 * <p>Rotation layout (144 bytes, prompt4 #124): {@code "DKM2"} | iterations (int) |
 * salt (16) | [IV (12) + wrapped key + tag (48)] for the current key | the same
 * 60-byte slot for the previous key (all zeroes when no rotation is pending).
 * Both slots use the file salt and iteration count with their own IV. Each file
 * update is written to a temporary file and atomically moved into place.
 */
public final class FileMasterKeyProvider implements RotatableMasterKeyProvider {

    private static final byte[] MAGIC_V1 = "DKM1".getBytes(StandardCharsets.US_ASCII);
    private static final byte[] MAGIC_V2 = "DKM2".getBytes(StandardCharsets.US_ASCII);
    private static final int ITERATIONS = 120_000;
    private static final int SALT_LENGTH = 16;
    private static final int IV_LENGTH = TdeCipher.IV_LENGTH;
    private static final int TAG_LENGTH = TdeCipher.TAG_LENGTH;
    private static final int KEY_LENGTH = 32;
    private static final int WRAPPED_LENGTH = KEY_LENGTH + TAG_LENGTH;
    private static final int SLOT_LENGTH = IV_LENGTH + WRAPPED_LENGTH;
    private static final int HEADER_LENGTH = MAGIC_V1.length + 4 + SALT_LENGTH;
    private static final int FILE_LENGTH_V1 = HEADER_LENGTH + SLOT_LENGTH;
    private static final int FILE_LENGTH_V2 = HEADER_LENGTH + 2 * SLOT_LENGTH;

    private final Path path;
    private final String passphrase;
    private byte[] masterKey;
    private byte[] previousMasterKey;

    private FileMasterKeyProvider(Path path, String passphrase, byte[] masterKey, byte[] previousMasterKey) {
        this.path = path;
        this.passphrase = passphrase;
        this.masterKey = masterKey.clone();
        this.previousMasterKey = previousMasterKey == null ? null : previousMasterKey.clone();
    }

    /** Creates a new v1 key file; fails if it already exists. */
    public static FileMasterKeyProvider create(Path path, String passphrase) throws IOException {
        char[] chars = requirePassphrase(passphrase);
        try {
            KeyFile fresh = new KeyFile(MAGIC_V1, ITERATIONS, randomBytes(SALT_LENGTH), randomBytes(IV_LENGTH),
                    null, null, null);
            byte[] keyBytes = randomBytes(KEY_LENGTH);
            byte[] wrapped = wrap(keyBytes, chars, fresh.salt, fresh.iterations, fresh.iv1);
            writeAtomic(path, encode(fresh, wrapped, null));
            return new FileMasterKeyProvider(path, passphrase, keyBytes, null);
        } catch (GeneralSecurityException e) {
            throw new IOException("Failed to create master key file: " + e.getMessage(), e);
        } finally {
            Arrays.fill(chars, '\0');
        }
    }

    /** Loads a v1 or v2 key file; a wrong passphrase or tampered file is rejected. */
    public static FileMasterKeyProvider open(Path path, String passphrase) throws IOException {
        char[] chars = requirePassphrase(passphrase);
        try {
            KeyFile parsed = decode(Files.readAllBytes(path));
            byte[] keyBytes = unwrap(parsed.wrapped1, chars, parsed.salt, parsed.iterations, parsed.iv1);
            byte[] previous = null;
            if (parsed.wrapped2 != null) {
                previous = unwrap(parsed.wrapped2, chars, parsed.salt, parsed.iterations, parsed.iv2);
            }
            return new FileMasterKeyProvider(path, passphrase, keyBytes, previous);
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
    public synchronized byte[] getMasterKey() {
        return masterKey.clone();
    }

    @Override
    public synchronized byte[] getPreviousMasterKey() {
        return previousMasterKey == null ? null : previousMasterKey.clone();
    }

    @Override
    public synchronized byte[] generateMasterKey() throws IOException {
        char[] chars = requirePassphrase(passphrase);
        try {
            KeyFile current = decode(Files.readAllBytes(path));
            byte[] previous = unwrap(current.wrapped1, chars, current.salt, current.iterations, current.iv1);
            byte[] newKey = randomBytes(KEY_LENGTH);
            byte[] newIv = randomBytes(IV_LENGTH);
            byte[] newWrapped = wrap(newKey, chars, current.salt, current.iterations, newIv);

            KeyFile rotated = new KeyFile(MAGIC_V2, current.iterations, current.salt,
                    newIv, current.iv1, null, current.wrapped1);
            writeAtomic(path, encode(rotated, newWrapped, current.wrapped1));

            Arrays.fill(masterKey, (byte) 0);
            masterKey = newKey;
            if (previousMasterKey != null) {
                Arrays.fill(previousMasterKey, (byte) 0);
            }
            previousMasterKey = previous;
            return newKey.clone();
        } catch (GeneralSecurityException e) {
            throw new IOException("Failed to rotate master key file: " + e.getMessage(), e);
        } finally {
            Arrays.fill(chars, '\0');
        }
    }

    @Override
    public synchronized void commitRotation() throws IOException {
        if (previousMasterKey == null) {
            return;
        }
        char[] chars = requirePassphrase(passphrase);
        try {
            KeyFile current = decode(Files.readAllBytes(path));
            byte[] iv = randomBytes(IV_LENGTH);
            byte[] wrapped = wrap(masterKey, chars, current.salt, current.iterations, iv);
            KeyFile committed = new KeyFile(MAGIC_V1, current.iterations, current.salt, iv, null, null, null);
            writeAtomic(path, encode(committed, wrapped, null));
            Arrays.fill(previousMasterKey, (byte) 0);
            previousMasterKey = null;
        } catch (GeneralSecurityException e) {
            throw new IOException("Failed to commit master key rotation: " + e.getMessage(), e);
        } finally {
            Arrays.fill(chars, '\0');
        }
    }

    /** Returns the key file path (for diagnostics). */
    public Path getPath() {
        return path;
    }

    private static KeyFile decode(byte[] file) throws IOException {
        if (file.length != FILE_LENGTH_V1 && file.length != FILE_LENGTH_V2) {
            throw new IOException("Invalid master key file length: " + file.length
                    + " (expected " + FILE_LENGTH_V1 + " or " + FILE_LENGTH_V2 + ")");
        }
        ByteBuffer in = ByteBuffer.wrap(file).order(ByteOrder.BIG_ENDIAN);
        byte[] magic = new byte[MAGIC_V1.length];
        in.get(magic);
        boolean v2 = Arrays.equals(magic, MAGIC_V2);
        if (!v2 && !Arrays.equals(magic, MAGIC_V1)) {
            throw new IOException("Invalid master key file magic");
        }
        int iterations = in.getInt();
        if (iterations < 1_000 || iterations > 10_000_000) {
            throw new IOException("Invalid PBKDF2 iteration count in master key file: " + iterations);
        }
        byte[] salt = new byte[SALT_LENGTH];
        byte[] iv1 = new byte[IV_LENGTH];
        byte[] wrapped1 = new byte[WRAPPED_LENGTH];
        in.get(salt).get(iv1).get(wrapped1);
        byte[] iv2 = null;
        byte[] wrapped2 = null;
        if (v2) {
            byte[] candidateIv = new byte[IV_LENGTH];
            byte[] candidateWrapped = new byte[WRAPPED_LENGTH];
            in.get(candidateIv).get(candidateWrapped);
            boolean empty = true;
            for (byte b : candidateWrapped) {
                if (b != 0) {
                    empty = false;
                    break;
                }
            }
            if (!empty) {
                iv2 = candidateIv;
                wrapped2 = candidateWrapped;
            }
        }
        return new KeyFile(v2 ? MAGIC_V2 : MAGIC_V1, iterations, salt, iv1, iv2, wrapped1, wrapped2);
    }

    private static byte[] encode(KeyFile kf, byte[] wrapped1, byte[] wrapped2) throws IOException {
        boolean v2 = Arrays.equals(kf.magic, MAGIC_V2);
        ByteBuffer out = ByteBuffer.allocate(v2 ? FILE_LENGTH_V2 : FILE_LENGTH_V1).order(ByteOrder.BIG_ENDIAN);
        out.put(kf.magic).putInt(kf.iterations).put(kf.salt).put(kf.iv1).put(wrapped1);
        if (v2) {
            if (kf.iv2 == null || wrapped2 == null) {
                throw new IOException("v2 key file requires a previous-key slot");
            }
            out.put(kf.iv2).put(wrapped2);
        }
        return out.array();
    }

    private static void writeAtomic(Path path, byte[] bytes) throws IOException {
        Path parent = path.toAbsolutePath().getParent();
        if (parent != null) {
            Files.createDirectories(parent);
        }
        Path tmp = path.resolveSibling(path.getFileName().toString() + ".tmp");
        Files.write(tmp, bytes, StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING,
                StandardOpenOption.WRITE);
        restrictPermissions(tmp);
        try {
            Files.move(tmp, path, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
        } catch (IOException atomicUnsupported) {
            Files.move(tmp, path, StandardCopyOption.REPLACE_EXISTING);
        }
    }

    private static byte[] wrap(byte[] keyBytes, char[] passphrase, byte[] salt, int iterations, byte[] iv)
            throws GeneralSecurityException {
        Cipher cipher = Cipher.getInstance("AES/GCM/NoPadding");
        cipher.init(Cipher.ENCRYPT_MODE, deriveKek(passphrase, salt, iterations), new GCMParameterSpec(TAG_LENGTH * 8, iv));
        return cipher.doFinal(keyBytes);
    }

    private static byte[] unwrap(byte[] wrapped, char[] passphrase, byte[] salt, int iterations, byte[] iv)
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

    private static byte[] randomBytes(int length) {
        byte[] bytes = new byte[length];
        new SecureRandom().nextBytes(bytes);
        return bytes;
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

    private static final class KeyFile {
        private final byte[] magic;
        private final int iterations;
        private final byte[] salt;
        private final byte[] iv1;
        private final byte[] iv2;
        private final byte[] wrapped1;
        private final byte[] wrapped2;

        private KeyFile(byte[] magic, int iterations, byte[] salt, byte[] iv1, byte[] iv2,
                        byte[] wrapped1, byte[] wrapped2) {
            this.magic = magic;
            this.iterations = iterations;
            this.salt = salt;
            this.iv1 = iv1;
            this.iv2 = iv2;
            this.wrapped1 = wrapped1;
            this.wrapped2 = wrapped2;
        }
    }
}
