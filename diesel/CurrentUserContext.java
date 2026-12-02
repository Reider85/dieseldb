package diesel;

import diesel.security.AuditRecord;

/**
 * Carries the authenticated user for the duration of a SQL statement so that
 * DEFAULT CURRENT_USER evaluates to the acting user. A thread-local is used
 * because DML execution receives a Table, not a Session.
 */
final class CurrentUserContext {
    private static final ThreadLocal<String> CURRENT = new ThreadLocal<>();

    private CurrentUserContext() {
    }

    static String get() {
        return CURRENT.get();
    }

    static void set(String user) {
        if (user == null) {
            CURRENT.remove();
        } else {
            CURRENT.set(user);
        }
    }

    static String currentUser() {
        String user = CURRENT.get();
        return user != null ? user : AuditRecord.USER_EMBEDDED;
    }
}
