package diesel;

import diesel.function.CurrentTenantFunction;
import diesel.security.AuditRecord;
import diesel.security.Session;

/**
 * Carries the acting identity for the duration of a SQL statement so that
 * DEFAULT CURRENT_USER, row-level security and current_tenant() see the same
 * values. A thread-local is used because DML execution receives a Table, not
 * a Session (prompt4 #119/#121).
 */
final class CurrentUserContext {
    private static final ThreadLocal<String> CURRENT = new ThreadLocal<>();
    private static final ThreadLocal<String> ACTIVE_ROLE = new ThreadLocal<>();
    private static final ThreadLocal<Session> SESSION = new ThreadLocal<>();

    private CurrentUserContext() {
    }

    record State(String user, String activeRole, String tenant, Session session) {
    }

    static State capture() {
        return new State(CURRENT.get(), ACTIVE_ROLE.get(),
                CurrentTenantFunction.currentTenant(), SESSION.get());
    }

    static void restore(State state) {
        set(state.user(), state.activeRole(), state.tenant(), state.session());
    }

    static void set(String user) {
        set(user, null, null, null);
    }

    static void set(String user, String activeRole, String tenant, Session session) {
        setThreadLocal(CURRENT, user);
        setThreadLocal(ACTIVE_ROLE, activeRole);
        CurrentTenantFunction.setTenant(tenant);
        setThreadLocal(SESSION, session);
    }

    private static <T> void setThreadLocal(ThreadLocal<T> local, T value) {
        if (value == null) {
            local.remove();
        } else {
            local.set(value);
        }
    }

    static String get() {
        return CURRENT.get();
    }

    /** The authenticated login, regardless of an active role. */
    static String currentLogin() {
        String user = CURRENT.get();
        return user != null ? user : AuditRecord.USER_EMBEDDED;
    }

    /** The effective identity: active role when set, otherwise the login. */
    static String currentUser() {
        String role = ACTIVE_ROLE.get();
        return role != null ? role : currentLogin();
    }

    static String activeRole() {
        return ACTIVE_ROLE.get();
    }

    static void setActiveRole(String role) {
        setThreadLocal(ACTIVE_ROLE, role);
    }

    static String currentTenant() {
        return CurrentTenantFunction.currentTenant();
    }

    static Session currentSession() {
        return SESSION.get();
    }
}
