package diesel.security.tde;

import java.io.IOException;

/**
 * Supplies the AES master key used to encrypt and decrypt data pages (prompt4 #123).
 *
 * <p>Providers are expected to cache the key after loading it so the per-page
 * encryption path never performs key-derivation work.
 */
public interface MasterKeyProvider {

    /**
     * Returns a copy of the 32-byte AES master key.
     *
     * @return the master key (never {@code null})
     * @throws IOException if the key cannot be loaded
     */
    byte[] getMasterKey() throws IOException;
}
