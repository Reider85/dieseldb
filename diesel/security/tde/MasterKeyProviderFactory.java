package diesel.security.tde;

import java.io.IOException;
import java.nio.file.Path;

/**
 * Selects the master-key provider configured by {@code tde.key.provider}
 * (prompt4 #124). Database uses this instead of hard-coding the local key file.
 */
public final class MasterKeyProviderFactory {

    private MasterKeyProviderFactory() {
        throw new AssertionError("No instances");
    }

    public static RotatableMasterKeyProvider create(String dataDir, String passphrase) throws IOException {
        String type = TdeConfig.getKeyProvider();
        switch (type) {
            case "file":
                return FileMasterKeyProvider.openOrCreate(resolveKeyFile(dataDir), passphrase);
            case "kms":
                String region = TdeConfig.getKmsRegion();
                String endpoint = TdeConfig.getKmsEndpoint();
                if (endpoint == null || endpoint.isEmpty()) {
                    endpoint = "https://kms." + region + ".amazonaws.com";
                }
                return KmsMasterKeyProvider.openOrCreate(new KmsHttpClient(endpoint, region),
                        TdeConfig.getKmsKeyId(), Path.of(dataDir, "master.key.kms"));
            case "vault":
                String addr = TdeConfig.getVaultAddr();
                if (addr == null || addr.isEmpty()) {
                    throw new IOException("tde.vault.addr is required when tde.key.provider=vault");
                }
                return VaultMasterKeyProvider.openOrCreate(new VaultHttpClient(addr, TdeConfig.getVaultToken()),
                        TdeConfig.getVaultPath(), TdeConfig.getVaultField(),
                        Path.of(dataDir, "master.key.vault"));
            default:
                throw new IOException("Unknown tde.key.provider: " + type
                        + " (expected file, kms or vault)");
        }
    }

    private static Path resolveKeyFile(String dataDir) {
        Path keyPath = Path.of(TdeConfig.getKeyFile());
        if (!keyPath.isAbsolute() && !"data".equals(dataDir)) {
            keyPath = Path.of(dataDir, keyPath.getFileName().toString());
        }
        return keyPath;
    }
}
