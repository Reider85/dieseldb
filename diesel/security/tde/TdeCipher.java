package diesel.security.tde;

import java.security.GeneralSecurityException;
import java.security.SecureRandom;
import java.util.Arrays;
import java.util.concurrent.atomic.AtomicLong;
import javax.crypto.Cipher;
import javax.crypto.spec.GCMParameterSpec;
import javax.crypto.spec.SecretKeySpec;

/**
 * AES-256-GCM cipher for transparent data-at-rest encryption (prompt4 #123).
 *
 * <p>Each page gets a fresh random 12-byte IV; the 128-bit authentication tag
 * is appended to the ciphertext by JCE. The cipher is thread-safe: JCE Cipher
 * instances are held per thread so the hot read path avoids repeated
 * {@code Cipher.getInstance} lookups while still being safe under concurrent
 * buffer-pool eviction. On x86 the JDK provider uses AES-NI automatically.
 */
public final class TdeCipher {

    public static final int IV_LENGTH = 12;
    public static final int TAG_LENGTH = 16;
    private static final String TRANSFORMATION = "AES/GCM/NoPadding";

    private final SecretKeySpec key;
    private final SecureRandom random = new SecureRandom();
    private final ThreadLocal<Cipher> ciphers;
    private final AtomicLong encryptCount = new AtomicLong();
    private final AtomicLong decryptCount = new AtomicLong();

    public TdeCipher(byte[] masterKey) {
        if (masterKey == null || (masterKey.length != 16 && masterKey.length != 24 && masterKey.length != 32)) {
            throw new IllegalArgumentException("AES master key must be 16, 24 or 32 bytes");
        }
        this.key = new SecretKeySpec(masterKey.clone(), "AES");
        this.ciphers = ThreadLocal.withInitial(() -> {
            try {
                return Cipher.getInstance(TRANSFORMATION);
            } catch (GeneralSecurityException e) {
                throw new IllegalStateException("AES/GCM is not available: " + e.getMessage(), e);
            }
        });
    }

    /**
     * Drops the cipher cached for the current thread. The next encrypt/decrypt
     * on this thread lazily creates a new one; call when a key is retired.
     */
    public void clearThreadCipher() {
        ciphers.remove();
    }

    /** Returns a fresh random IV for one page. */
    public byte[] newIv() {
        byte[] iv = new byte[IV_LENGTH];
        random.nextBytes(iv);
        return iv;
    }

    /**
     * Encrypts plaintext, returning ciphertext followed by the 16-byte GCM tag.
     */
    public byte[] encrypt(byte[] plaintext, byte[] iv) throws GeneralSecurityException {
        requireIv(iv);
        Cipher cipher = ciphers.get();
        cipher.init(Cipher.ENCRYPT_MODE, key, new GCMParameterSpec(TAG_LENGTH * 8, iv));
        byte[] result = cipher.doFinal(plaintext);
        encryptCount.incrementAndGet();
        return result;
    }

    /**
     * Decrypts ciphertext with its trailing GCM tag; throws when authentication fails.
     */
    public byte[] decrypt(byte[] ciphertextAndTag, byte[] iv) throws GeneralSecurityException {
        requireIv(iv);
        if (ciphertextAndTag == null || ciphertextAndTag.length < TAG_LENGTH) {
            throw new IllegalArgumentException("Ciphertext too short for a GCM tag");
        }
        Cipher cipher = ciphers.get();
        cipher.init(Cipher.DECRYPT_MODE, key, new GCMParameterSpec(TAG_LENGTH * 8, iv));
        byte[] result = cipher.doFinal(ciphertextAndTag);
        decryptCount.incrementAndGet();
        return result;
    }

    public long getEncryptCount() {
        return encryptCount.get();
    }

    public long getDecryptCount() {
        return decryptCount.get();
    }

    public void resetCounts() {
        encryptCount.set(0);
        decryptCount.set(0);
    }

    private static void requireIv(byte[] iv) {
        if (iv == null || iv.length != IV_LENGTH) {
            throw new IllegalArgumentException("GCM IV must be " + IV_LENGTH + " bytes");
        }
    }

    /** Wipes a key buffer after use. */
    public static void wipe(byte[] keyBytes) {
        if (keyBytes != null) {
            Arrays.fill(keyBytes, (byte) 0);
        }
    }
}
