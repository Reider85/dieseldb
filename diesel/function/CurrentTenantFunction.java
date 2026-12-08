package diesel.function;

/**
 * The {@code CURRENT_TENANT()} SQL function (prompt4 #121). The value comes
 * from the session's tenant id, published as a thread-local so expression
 * evaluation and RLS policy injection share the same value.
 */
public final class CurrentTenantFunction {
    public static final String NAME = "CURRENT_TENANT";

    private static final ThreadLocal<String> TENANT = new ThreadLocal<>();

    private CurrentTenantFunction() {
    }

    /** Tenant id of the current session, or null when none was set. */
    public static String currentTenant() {
        return TENANT.get();
    }

    public static void setTenant(String tenant) {
        if (tenant == null || tenant.isBlank()) {
            TENANT.remove();
        } else {
            TENANT.set(tenant);
        }
    }
}
