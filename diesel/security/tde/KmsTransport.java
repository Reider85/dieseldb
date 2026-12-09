package diesel.security.tde;

import java.io.IOException;

/**
 * Pluggable transport for the AWS KMS data-key operations used by
 * {@link KmsMasterKeyProvider} (prompt4 #124). Implementations speak the KMS
 * JSON protocol over HTTP; tests inject a fake or a local HTTP mock.
 */
public interface KmsTransport {

    /**
     * Generates a 256-bit data key protected by the configured KMS key.
     *
     * @param keyId KMS key id or alias
     * @return plaintext key and its encrypted blob
     * @throws IOException if the request fails or the response is malformed
     */
    DataKey generateDataKey(String keyId) throws IOException;

    /**
     * Decrypts a previously generated data-key blob.
     *
     * @param keyId KMS key id or alias (may be {@code null})
     * @param encryptedBlob KMS ciphertext blob
     * @return plaintext 32-byte key
     * @throws IOException if the request fails or the response is malformed
     */
    byte[] decryptDataKey(String keyId, byte[] encryptedBlob) throws IOException;

    /** A generated data key: plaintext bytes plus the KMS-encrypted blob. */
    final class DataKey {
        private final byte[] plaintext;
        private final byte[] encryptedBlob;

        public DataKey(byte[] plaintext, byte[] encryptedBlob) {
            this.plaintext = plaintext.clone();
            this.encryptedBlob = encryptedBlob.clone();
        }

        public byte[] getPlaintext() {
            return plaintext.clone();
        }

        public byte[] getEncryptedBlob() {
            return encryptedBlob.clone();
        }
    }
}
