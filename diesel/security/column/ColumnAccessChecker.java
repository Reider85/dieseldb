package diesel.security.column;

import diesel.security.AccessDeniedException;
import diesel.security.Authorizer;
import diesel.security.Privilege;
import diesel.security.Session;
import java.util.Collection;

/**
 * Enforces column-scoped SELECT/UPDATE privileges (prompt4 #122, R3-036).
 * Table-wide grants and ADMIN continue to cover every column, so the checker
 * only rejects a column that no applicable grant covers.
 */
public final class ColumnAccessChecker {

    private ColumnAccessChecker() {
    }

    /** Checks every column against the single target table. */
    public static void check(Authorizer authorizer, Session session, Privilege.Action action,
                             String table, Collection<String> columns) {
        for (String column : columns) {
            if (!authorizer.hasColumnPrivilege(session, action, table, column)) {
                throw denied(session, action, table, column);
            }
        }
    }

    /**
     * Checks every column against any of the given tables (JOIN projections
     * can belong to different tables).
     */
    public static void checkAnyTable(Authorizer authorizer, Session session, Privilege.Action action,
                                     Collection<String> tables, Collection<String> columns) {
        for (String column : columns) {
            boolean allowed = false;
            for (String table : tables) {
                if (authorizer.hasColumnPrivilege(session, action, table, column)) {
                    allowed = true;
                    break;
                }
            }
            if (!allowed) {
                throw denied(session, action, tables.isEmpty() ? "" : tables.iterator().next(), column);
            }
        }
    }

    private static AccessDeniedException denied(Session session, Privilege.Action action,
                                                 String table, String column) {
        String identity = session.getActiveRole() != null ? session.getActiveRole() : session.getUserName();
        return new AccessDeniedException("Access denied: user '" + identity + "' has no "
                + action + " privilege on column " + table + "." + column);
    }
}
