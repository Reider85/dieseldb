package diesel.security;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Authorizer that checks privileges before executing queries (prompt4 #32, R3-008 step 3/4).
 * Maintains per-session privilege caches and handles invalidation.
 */
public final class Authorizer {

    private static final String PASSWORD_CHANGE_REQUIRED_PREFIX = "Password change required: user '";
    private static final String MUST_CHANGE_PASSWORD_SUFFIX = "' must change password first";

    private final UserStore userStore;
    private final Map<String, PrivilegeCache> sessionCaches = new ConcurrentHashMap<>();
    
    /**
     * Creates an authorizer that uses the given user store.
     */
    public Authorizer(UserStore userStore) {
        this.userStore = userStore;
    }
    
    /**
     * Checks if the session has the specified privilege on the specified table.
     * Also enforces must-change password policy and handles ADMIN privilege.
     *
     * @throws AccessDeniedException if the access is denied
     */
    public void check(Session session, Privilege.Action action, String tableName) {
        // Check must-change password policy
        if (session.isMustChangePassword()) {
            throw new AccessDeniedException(
                PASSWORD_CHANGE_REQUIRED_PREFIX + identity(session) + MUST_CHANGE_PASSWORD_SUFFIX);
        }
        
        PrivilegeCache cache = getCachedPrivileges(session);
        
        // ADMIN privilege grants access to everything
        if (cache.hasAdminPrivilege()) {
            return;
        }
        
        if (!cache.hasAnyColumnPrivilege(action, tableName)) {
            throw new AccessDeniedException(
                "Access denied: user '" + identity(session) +
                "' has no " + action + " privilege on " + 
                (tableName.isEmpty() ? "database" : tableName));
        }
    }
    
    /**
     * Checks if the session has any of the specified privileges on the specified table.
     * Also enforces must-change password policy and handles ADMIN privilege.
     *
     * @throws AccessDeniedException if all privileges are denied
     */
    public void checkAny(Session session, Set<Privilege.Action> actions, String tableName) {
        // Check must-change password policy
        if (session.isMustChangePassword()) {
            throw new AccessDeniedException(
                PASSWORD_CHANGE_REQUIRED_PREFIX + identity(session) + MUST_CHANGE_PASSWORD_SUFFIX);
        }
        
        PrivilegeCache cache = getCachedPrivileges(session);
        
        // ADMIN privilege grants access to everything
        if (cache.hasAdminPrivilege()) {
            return;
        }
        
        boolean any = false;
        for (Privilege.Action candidate : actions) {
            if (cache.hasAnyColumnPrivilege(candidate, tableName)) {
                any = true;
                break;
            }
        }
        if (!any) {
            throw new AccessDeniedException(
                "Access denied: user '" + identity(session) +
                "' has none of " + actions + " privilege on " + 
                (tableName.isEmpty() ? "database" : tableName));
        }
    }
    
    /**
     * Returns true when the acting identity may access one column for the
     * given action. ADMIN and table-wide grants cover every column; a
     * column-scoped grant covers only its listed columns (prompt4 #122).
     */
    public boolean hasColumnPrivilege(Session session, Privilege.Action action,
                                      String tableName, String column) {
        if (session.isMustChangePassword()) {
            throw new AccessDeniedException(
                    PASSWORD_CHANGE_REQUIRED_PREFIX + identity(session) + MUST_CHANGE_PASSWORD_SUFFIX);
        }
        return getCachedPrivileges(session).hasColumnPrivilege(action, tableName, column);
    }

    /**
     * Invalidates all privilege caches. Call this after any GRANT or REVOKE
     * operation. The caches are additionally keyed off the UserStore's
     * change counter, so direct store mutations are seen even without this.
     */
    public void invalidateAll() {
        sessionCaches.clear();
    }
    
    /**
     * Gets or builds the privilege cache for the given session. A cache is
     * rebuilt whenever the UserStore's grant/role change counter moves past
     * the version the cache was built with (prompt4 #32: GRANT/REVOKE must be
     * immediately visible on active sessions).
     */
    private record PrivilegeSet(boolean hasAdmin, Set<String> entries) {
    }

    private PrivilegeCache getCachedPrivileges(Session session) {
        long version = userStore.getChangeCounter();
        String activeRole = session.getActiveRole();
        UUID tokenId = session.getToken().getId();
        String cacheKey = tokenId + "|" + (activeRole == null ? "" : activeRole);
        PrivilegeCache cached = sessionCaches.get(cacheKey);
        if (cached != null && cached.getEpoch() == version) {
            return cached;
        }

        // Build fresh cache. With an active role, only that role's privileges
        // apply (PostgreSQL SET ROLE semantics, prompt4 #121).
        List<Role> roles = activeRole == null
                ? userStore.rolesOfUser(session.getUserName())
                : userStore.findRole(activeRole).map(List::of).orElseGet(List::of);
        PrivilegeSet privileges = collectPrivileges(roles);
        PrivilegeCache fresh = new PrivilegeCache(version, privileges.hasAdmin(), privileges.entries());
        sessionCaches.put(cacheKey, fresh);
        return fresh;
    }

    private PrivilegeSet collectPrivileges(List<Role> roles) {
        boolean hasAdmin = false;
        Set<String> privileges = new HashSet<>();
        for (Role role : roles) {
            for (Privilege priv : userStore.privilegesOfRole(role.getName())) {
                if (Privilege.Action.ADMIN.equals(priv.getAction())) {
                    hasAdmin = true;
                }
                addPrivilege(privileges, priv);
            }
        }
        return new PrivilegeSet(hasAdmin, privileges);
    }

    private static void addPrivilege(Set<String> privileges, Privilege priv) {
        // Normalize like PrivilegeCache does for lookups: unquoted SQL
        // identifiers are stored uppercase, so grants must match that.
        String table = priv.getTableName() == null ? "" : priv.getTableName().toUpperCase(Locale.ROOT);
        if (priv.getColumns().isEmpty()) {
            privileges.add(priv.getAction().name() + "|" + table);
        }
        for (String column : priv.getColumns()) {
            privileges.add(priv.getAction().name() + "|" + table + "|"
                    + column.toUpperCase(Locale.ROOT));
        }
    }

    private String identity(Session session) {
        return session.getActiveRole() != null ? session.getActiveRole() : session.getUserName();
    }
}