package diesel.optimizer;

import diesel.ConfigLoader;

public final class CboSettings {
    private CboSettings() {
    }

    public static boolean enabled() {
        return ConfigLoader.getEnableCbo();
    }
}
