package diesel.security.tde;

import java.io.IOException;

/**
 * A {@link MasterKeyProvider} that can generate a successor master key and keep
 * the previous one readable while pages are being re-encrypted (prompt4 #124).
 *
 * <p>{@link KeyRotationManager} calls {@link #generateMasterKey()} first, then
 * rewrites every page under the new key, and finally calls
 * {@link #commitRotation()} to drop the previous key. A restart in between
 * still finds both keys, so pages that were not rewritten yet remain readable.
 */
public interface RotatableMasterKeyProvider extends MasterKeyProvider {

    /**
     * Generates and persists a new master key, retaining the current one as previous.
     *
     * @return the new 32-byte master key (a copy)
     * @throws IOException if the new key cannot be generated or persisted
     */
    byte[] generateMasterKey() throws IOException;

    /**
     * Returns the previous master key, or {@code null} when no rotation is pending.
     *
     * @return a copy of the previous key, or {@code null}
     * @throws IOException if the previous key cannot be fetched
     */
    @SuppressWarnings("java:S1168") // null = no rotation pending (all provider implementations and tests share this contract)
    default byte[] getPreviousMasterKey() throws IOException {
        return null;
    }

    /**
     * Permanently drops the previous key once all pages have been re-encrypted.
     *
     * @throws IOException if the provider state cannot be updated
     */
    void commitRotation() throws IOException;
}
