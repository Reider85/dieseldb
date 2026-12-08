package diesel.security.rls;

import diesel.security.Session;
import diesel.security.UserStore;

/**
 * Decides whether the acting identity skips row-level security entirely
 * (prompt4 #121): {@code BYPASSRLS} role attribute, inherited role attributes
 * and the superuser (ADMIN) privilege.
 */
public final class BypassRlsChecker {
    private BypassRlsChecker() {
    }

    public static boolean bypass(UserStore store, Session session) {
        return bypass(store, session.getUserName(), session.getActiveRole());
    }

    public static boolean bypass(UserStore store, String login, String activeRole) {
        return store != null && store.hasBypassRls(login, activeRole);
    }
}
