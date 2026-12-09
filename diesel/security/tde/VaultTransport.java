package diesel.security.tde;

import java.io.IOException;

/**
 * Pluggable transport for HashiCorp Vault KV secret operations used by
 * {@link VaultMasterKeyProvider} (prompt4 #124).
 */
public interface VaultTransport {

    /**
     * Reads a base64-encoded key from a KV v2 path at an optional version.
     *
     * @param path secret path (without the {@code /v1/} prefix)
     * @param version specific version, or {@code null} for the current one
     * @param field name of the base64 field inside the secret data
     * @return decoded key bytes and the version that was read
     * @throws IOException if the read fails or the response is malformed
     */
    VaultKey read(String path, Integer version, String field) throws IOException;

    /**
     * Writes a new base64-encoded key, creating a new KV version.
     *
     * @param path secret path
     * @param field name of the base64 field inside the secret data
     * @param key 32-byte key
     * @return the version created by Vault
     * @throws IOException if the write fails
     */
    int write(String path, String field, byte[] key) throws IOException;

    /** A key read from Vault together with its KV version. */
    final class VaultKey {
        private final byte[] key;
        private final int version;

        public VaultKey(byte[] key, int version) {
            this.key = key.clone();
            this.version = version;
        }

        public byte[] getKey() {
            return key.clone();
        }

        public int getVersion() {
            return version;
        }
    }
}
