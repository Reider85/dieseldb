package diesel.security.tde;

import java.security.GeneralSecurityException;

/**
 * A page cipher with a current key and an optional previous key (prompt4 #124).
 *
 * <p>New writes always use the current key. Reads first try the current key and
 * fall back to the previous one when GCM authentication fails; this is what
 * keeps pages that were not yet rewritten during rotation readable, including
 * after a restart with the rotation half-finished. The old key is dropped only
 * after every page has been re-encrypted.
 */
public final class RotatingTdeCipher {

    private static final class Keys {
        private final TdeCipher current;
        private final TdeCipher previous;

        private Keys(TdeCipher current, TdeCipher previous) {
            this.current = current;
            this.previous = previous;
        }
    }

    private final java.util.concurrent.atomic.AtomicReference<Keys> keys;

    public RotatingTdeCipher(byte[] masterKey) {
        this.keys = new java.util.concurrent.atomic.AtomicReference<>(new Keys(new TdeCipher(masterKey), null));
    }

    /** Wraps existing cipher objects (used by the step-1 PageCipher constructor). */
    public RotatingTdeCipher(TdeCipher current, TdeCipher previous) {
        if (current == null) {
            throw new IllegalArgumentException("current cipher must not be null");
        }
        this.keys = new java.util.concurrent.atomic.AtomicReference<>(new Keys(current, previous));
    }

    public byte[] newIv() {
        return keys.get().current.newIv();
    }

    public byte[] encrypt(byte[] plaintext, byte[] iv) throws GeneralSecurityException {
        return keys.get().current.encrypt(plaintext, iv);
    }

    public byte[] decrypt(byte[] ciphertextAndTag, byte[] iv) throws GeneralSecurityException {
        Keys snapshot = keys.get();
        try {
            return snapshot.current.decrypt(ciphertextAndTag, iv);
        } catch (GeneralSecurityException currentFailure) {
            if (snapshot.previous == null) {
                throw currentFailure;
            }
            return snapshot.previous.decrypt(ciphertextAndTag, iv);
        }
    }

    /** Swaps in a new key while retaining the old one for reads. */
    public void rotate(byte[] newMasterKey) {
        Keys snapshot = keys.get();
        keys.set(new Keys(new TdeCipher(newMasterKey), snapshot.current));
    }

    /** Drops the previous key once rotation is complete. */
    public void dropPrevious() {
        Keys snapshot = keys.get();
        if (snapshot.previous != null) {
            snapshot.previous.clearThreadCipher();
            keys.set(new Keys(snapshot.current, null));
        }
    }

    public boolean hasPrevious() {
        return keys.get().previous != null;
    }

    public long getEncryptCount() {
        return keys.get().current.getEncryptCount();
    }

    public long getDecryptCount() {
        Keys snapshot = keys.get();
        long count = snapshot.current.getDecryptCount();
        return snapshot.previous == null ? count : count + snapshot.previous.getDecryptCount();
    }

    public void resetCounts() {
        Keys snapshot = keys.get();
        snapshot.current.resetCounts();
        if (snapshot.previous != null) {
            snapshot.previous.resetCounts();
        }
    }
}
