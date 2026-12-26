package diesel.security;

import diesel.security.column.ColumnPrivilege;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicLong;

/**
 * CRUD over the RBAC system tables (prompt4 #30, R3-008 step 1/4).
 *
 * <p>Users and roles are stored through a {@link UserStoreBackend} backed by
 * the engine's {@code DIESEL_USERS}/{@code DIESEL_ROLES}/
 * {@code DIESEL_USER_ROLES}/{@code DIESEL_PRIVILEGES} tables. All column
 * values are Strings (UUID/timestamp encoded) so every storage format
 * round-trips them identically.
 */
public final class UserStore {

    /** Account bootstrapped on the first server start (prompt4 #31). */
    public static final String ADMIN_NAME = "admin";

    /** Bootstrap / reset password for {@link #ADMIN_NAME}; must be changed at first login. */
    public static final String DEFAULT_ADMIN_PASSWORD = "admin";

    private static final String USER_PREFIX = "User '";
    private static final String ROLE_PREFIX = "Role '";
    private static final String DOES_NOT_EXIST = "' does not exist";
    private static final String COL_USER_ID = "USER_ID";
    private static final String COL_ROLE_ID = "ROLE_ID";
    private static final String COL_ACTION = "ACTION";
    private static final String COL_TABLE_NAME = "TABLE_NAME";
    private static final String COL_COLUMNS = "COLUMNS";
    private static final String COL_CREATED_AT = "CREATED_AT";

    private final UserStoreBackend backend;
    private final PasswordHasher hasher;

    /**
     * Monotonically bumped on every grant/role-membership mutation
     * (prompt4 #32). Privilege caches are keyed off this counter so an
     * active session sees GRANT/REVOKE effects immediately.
     */
    private final AtomicLong changeCounter = new AtomicLong(0);

    public UserStore(UserStoreBackend backend, PasswordHasher hasher) {
        this.backend = Objects.requireNonNull(backend, "backend");
        this.hasher = Objects.requireNonNull(hasher, "hasher");
    }

    /** Returns the current grant/role mutation counter. */
    public long getChangeCounter() {
        return changeCounter.get();
    }

    private void bumpChangeCounter() {
        changeCounter.incrementAndGet();
    }

    /** Returns the hasher in use (step 31 verifies passwords through it). */
    public PasswordHasher getPasswordHasher() {
        return hasher;
    }

    /**
     * Creates a user with a salted password hash.
     *
     * @throws UserExistsException when the name is already taken
     * @throws IllegalArgumentException when name or password is blank
     */
    public User createUser(String name, String password) {
        requireName(name, "User");
        if (password == null || password.isEmpty()) {
            throw new IllegalArgumentException("Password must not be null or empty");
        }
        if (findUser(name).isPresent()) {
            throw new UserExistsException(USER_PREFIX + name + "' already exists");
        }
        User user = new User(UUID.randomUUID(), name, hasher.hash(password), LocalDateTime.now());
        backend.appendRow(UserStoreBackend.USERS, userRow(user));
        return user;
    }

    /**
     * Creates a role.
     *
     * @throws RoleExistsException when the name is already taken
     * @throws IllegalArgumentException when the name is blank
     */
    public Role createRole(String name) {
        return createRole(name, false);
    }

    /**
     * Creates a role, optionally with the BYPASSRLS attribute (prompt4 #121).
     */
    public Role createRole(String name, boolean bypassRls) {
        requireName(name, "Role");
        if (findRole(name).isPresent()) {
            throw new RoleExistsException(ROLE_PREFIX + name + "' already exists");
        }
        Role role = new Role(UUID.randomUUID(), name, LocalDateTime.now(), bypassRls);
        backend.appendRow(UserStoreBackend.ROLES, roleRow(role));
        return role;
    }

    /** Sets or clears the BYPASSRLS attribute of an existing role. */
    public void setRoleBypassRls(String name, boolean bypassRls) {
        Role role = findRole(name)
                .orElseThrow(() -> new RoleNotFoundException(ROLE_PREFIX + name + DOES_NOT_EXIST));
        backend.updateRow(UserStoreBackend.ROLES,
                roleRow(new Role(role.getId(), role.getName(), role.getCreatedAt(), bypassRls)));
        bumpChangeCounter();
    }

    /** True when the named role carries BYPASSRLS. */
    public boolean isBypassRlsRole(String name) {
        return findRole(name).map(Role::isBypassRls).orElse(false);
    }

    /**
     * Resolves RLS bypass for the effective identity: the active role when one
     * is set, otherwise the user's inherited roles plus superuser (ADMIN).
     */
    public boolean hasBypassRls(String userName, String activeRole) {
        if (activeRole != null && !activeRole.isBlank()) {
            return isBypassRlsRole(activeRole);
        }
        for (Role role : rolesOfUser(userName)) {
            if (role.isBypassRls()) {
                return true;
            }
        }
        for (Role role : rolesOfUser(userName)) {
            for (Privilege privilege : privilegesOfRole(role.getName())) {
                if (privilege.getAction() == Privilege.Action.ADMIN) {
                    return true;
                }
            }
        }
        return false;
    }

    /**
     * Grants an existing role to an existing user. Granting the same role
     * twice is a no-op.
     *
     * @throws UserNotFoundException when the user does not exist
     * @throws RoleNotFoundException when the role does not exist
     */
    public void grantRoleToUser(String userName, String roleName) {
        User user = findUser(userName)
                .orElseThrow(() -> new UserNotFoundException(USER_PREFIX + userName + DOES_NOT_EXIST));
        Role role = findRole(roleName)
                .orElseThrow(() -> new RoleNotFoundException(ROLE_PREFIX + roleName + DOES_NOT_EXIST));
        for (Map<String, Object> row : backend.readAll(UserStoreBackend.USER_ROLES)) {
            if (user.getId().toString().equals(row.get(COL_USER_ID))
                    && role.getId().toString().equals(row.get(COL_ROLE_ID))) {
                return;
            }
        }
        Map<String, Object> grant = new LinkedHashMap<>();
        grant.put("ID", UUID.randomUUID().toString());
        grant.put(COL_USER_ID, user.getId().toString());
        grant.put(COL_ROLE_ID, role.getId().toString());
        backend.appendRow(UserStoreBackend.USER_ROLES, grant);
        bumpChangeCounter();
    }

    /**
     * Revokes a previously granted role from a user (prompt4 #32). Revoking
     * a role the user does not hold is a no-op.
     *
     * @throws UserNotFoundException when the user does not exist
     * @throws RoleNotFoundException when the role does not exist
     */
    public void revokeRoleFromUser(String userName, String roleName) {
        User user = findUser(userName)
                .orElseThrow(() -> new UserNotFoundException(USER_PREFIX + userName + DOES_NOT_EXIST));
        Role role = findRole(roleName)
                .orElseThrow(() -> new RoleNotFoundException(ROLE_PREFIX + roleName + DOES_NOT_EXIST));
        List<Map<String, Object>> memberships = backend.readAll(UserStoreBackend.USER_ROLES);
        for (Map<String, Object> row : memberships) {
            if (user.getId().toString().equals(row.get(COL_USER_ID))
                    && role.getId().toString().equals(row.get(COL_ROLE_ID))) {
                backend.deleteRow(UserStoreBackend.USER_ROLES, row.get("ID").toString());
                bumpChangeCounter();
                return;
            }
        }
    }

    /**
     * Replaces the user's password hash (prompt4 #31). The freshly hashed
     * value carries no must-change flag, so a successful call clears a
     * pending forced change.
     *
     * @param userName  the account to update
     * @param newPassword the new plaintext password
     * @throws UserNotFoundException when the user does not exist
     * @throws IllegalArgumentException when the password is null or empty
     */
    public void updatePassword(String userName, String newPassword) {
        requireName(userName, "User");
        if (newPassword == null || newPassword.isEmpty()) {
            throw new IllegalArgumentException("Password must not be null or empty");
        }
        User user = findUser(userName)
                .orElseThrow(() -> new UserNotFoundException(USER_PREFIX + userName + DOES_NOT_EXIST));
        // Hash the new password and clear any must-change flag
        String newHash = PasswordHasher.withoutMustChangeFlag(hasher.hash(newPassword));
        User updated = new User(user.getId(), user.getName(), newHash, user.getCreatedAt());
        backend.updateRow(UserStoreBackend.USERS, userRow(updated));
    }

    /**
     * Deletes a user together with its role memberships (prompt4 #144).
     * The bootstrap admin account is protected from deletion.
     *
     * @throws UserNotFoundException when the user does not exist
     */
    public void deleteUser(String name) {
        if (ADMIN_NAME.equals(name)) {
            throw new IllegalStateException("The admin account cannot be dropped");
        }
        User user = findUser(name)
                .orElseThrow(() -> new UserNotFoundException(USER_PREFIX + name + DOES_NOT_EXIST));
        String userId = user.getId().toString();
        for (Map<String, Object> row : new ArrayList<>(backend.readAll(UserStoreBackend.USER_ROLES))) {
            if (userId.equals(String.valueOf(row.get(COL_USER_ID)))) {
                backend.deleteRow(UserStoreBackend.USER_ROLES, String.valueOf(row.get("ID")));
            }
        }
        backend.deleteRow(UserStoreBackend.USERS, userId);
        bumpChangeCounter();
    }

    /**
     * Deletes a role together with its memberships and privileges (prompt4 #144).
     * The built-in admin role is protected from deletion.
     *
     * @throws RoleNotFoundException when the role does not exist
     */
    public void deleteRole(String name) {
        if (ADMIN_NAME.equals(name)) {
            throw new IllegalStateException("The admin role cannot be dropped");
        }
        Role role = findRole(name)
                .orElseThrow(() -> new RoleNotFoundException(ROLE_PREFIX + name + DOES_NOT_EXIST));
        String roleId = role.getId().toString();
        for (Map<String, Object> row : new ArrayList<>(backend.readAll(UserStoreBackend.USER_ROLES))) {
            if (roleId.equals(String.valueOf(row.get(COL_ROLE_ID)))) {
                backend.deleteRow(UserStoreBackend.USER_ROLES, String.valueOf(row.get("ID")));
            }
        }
        for (Map<String, Object> row : new ArrayList<>(backend.readAll(UserStoreBackend.PRIVILEGES))) {
            if (roleId.equals(String.valueOf(row.get(COL_ROLE_ID)))) {
                backend.deleteRow(UserStoreBackend.PRIVILEGES, String.valueOf(row.get("ID")));
            }
        }
        backend.deleteRow(UserStoreBackend.ROLES, roleId);
        bumpChangeCounter();
    }

    /** Returns all accounts, newest-first order left to the caller (prompt4 #144). */
    public List<User> allUsers() {
        List<User> users = new ArrayList<>();
        for (Map<String, Object> row : backend.readAll(UserStoreBackend.USERS)) {
            users.add(userFromRow(row));
        }
        return users;
    }

    /** Returns all roles (prompt4 #144). */
    public List<Role> allRoles() {
        List<Role> roles = new ArrayList<>();
        for (Map<String, Object> row : backend.readAll(UserStoreBackend.ROLES)) {
            roles.add(roleFromRow(row));
        }
        return roles;
    }

    /**
     * Bootstraps the {@link #ADMIN_NAME}/{@link #DEFAULT_ADMIN_PASSWORD}
     * account on the very first run (prompt4 #31, no users exist yet).
     * The account is flagged so the first login must change the password.
     * Also ensures admin role and privileges (prompt4 #32).
     *
     * @return the admin user; when bootstrap is skipped because users are
     *         already present, the admin itself (or the first user when no
     *         account is named {@code admin})
     */
    public synchronized User ensureDefaultAdmin() {
        ensureAdminPrivileges();
        Optional<User> admin = findUser(ADMIN_NAME);
        if (admin.isPresent()) {
            return admin.get();
        }
        for (Map<String, Object> row : backend.readAll(UserStoreBackend.USERS)) {
            return userFromRow(row);
        }
        return createAdminWithFlag();
    }

    /**
     * Restores the admin account to the bootstrap state: password
     * {@link #DEFAULT_ADMIN_PASSWORD} plus the forced-change flag
     * (prompt4 #31 {@code --reset-admin}). Recreates the account when it
     * was removed. Also ensures admin role and privileges (prompt4 #32).
     *
     * @return the admin user
     */
    public synchronized User resetAdminPassword() {
        ensureAdminPrivileges();
        String hash = PasswordHasher.withMustChangeFlag(hasher.hash(DEFAULT_ADMIN_PASSWORD));
        User existing = findUser(ADMIN_NAME).orElse(null);
        if (existing != null) {
            User reset = new User(existing.getId(), existing.getName(), hash, existing.getCreatedAt());
            backend.updateRow(UserStoreBackend.USERS, userRow(reset));
            return reset;
        }
        User created = new User(UUID.randomUUID(), ADMIN_NAME, hash, LocalDateTime.now());
        backend.appendRow(UserStoreBackend.USERS, userRow(created));
        // ensureAdminPrivileges() ran before the account existed, so the
        // admin-role membership could not be granted then - grant it now.
        grantRoleToUser(ADMIN_NAME, ADMIN_NAME);
        return created;
    }

    private User createAdminWithFlag() {
        String hash = PasswordHasher.withMustChangeFlag(hasher.hash(DEFAULT_ADMIN_PASSWORD));
        User admin = new User(UUID.randomUUID(), ADMIN_NAME, hash, LocalDateTime.now());
        backend.appendRow(UserStoreBackend.USERS, userRow(admin));
        // Assign admin role to the admin user (the role setup ran while no
        // admin user existed yet, so it could not grant membership itself).
        grantRoleToUser(ADMIN_NAME, ADMIN_NAME);
        return admin;
    }

    /** Returns the user with the given name, when present. */
    public Optional<User> findUser(String name) {
        if (name == null || name.isEmpty()) {
            return Optional.empty();
        }
        for (Map<String, Object> row : backend.readAll(UserStoreBackend.USERS)) {
            if (name.equals(row.get("NAME"))) {
                return Optional.of(userFromRow(row));
            }
        }
        return Optional.empty();
    }

    /** True when a user with the given name exists. */
    public boolean userExists(String name) {
        return findUser(name).isPresent();
    }

    /** True when a role with the given name exists. */
    public boolean roleExists(String name) {
        return findRole(name).isPresent();
    }

    /** Returns the role with the given name, when present. */
    public Optional<Role> findRole(String name) {
        if (name == null || name.isEmpty()) {
            return Optional.empty();
        }
        for (Map<String, Object> row : backend.readAll(UserStoreBackend.ROLES)) {
            if (name.equals(row.get("NAME"))) {
                return Optional.of(roleFromRow(row));
            }
        }
        return Optional.empty();
    }

    /** Returns every role granted to the user; empty for unknown users. */
    public List<Role> rolesOfUser(String userName) {
        Optional<User> user = findUser(userName);
        if (user.isEmpty()) {
            return List.of();
        }
        String userId = user.get().getId().toString();
        List<Role> roles = new ArrayList<>();
        for (Map<String, Object> grant : backend.readAll(UserStoreBackend.USER_ROLES)) {
            if (!userId.equals(grant.get(COL_USER_ID))) {
                continue;
            }
            String roleId = String.valueOf(grant.get(COL_ROLE_ID));
            for (Map<String, Object> roleRow : backend.readAll(UserStoreBackend.ROLES)) {
                if (roleId.equals(roleRow.get("ID"))) {
                    roles.add(roleFromRow(roleRow));
                    break;
                }
            }
        }
        return roles;
    }

    /**
     * Grants a privilege to a role. Granting the same privilege
     * twice is a no-op.
     *
     * @throws RoleNotFoundException when the role does not exist
     * @throws IllegalArgumentException when action or table name is null/empty
     */
    public void grantPrivilege(String roleName, Privilege.Action action, String tableName) {
        grantPrivilege(roleName, action, tableName, List.of());
    }

    /**
     * Grants a privilege scoped to the given columns (prompt4 #122). An empty
     * column list remains a table-wide grant.
     */
    public void grantPrivilege(String roleName, Privilege.Action action, String tableName,
                               Collection<String> columns) {
        requireName(roleName, "Role");
        if (action == null) {
            throw new IllegalArgumentException("Action must not be null");
        }
        if (tableName == null) {
            tableName = "";
        }
        String encodedColumns = new ColumnPrivilege(action, tableName, columns == null ? null : new java.util.TreeSet<>(columns)).encodedColumns();
        Role role = findRole(roleName)
                .orElseThrow(() -> new RoleNotFoundException(ROLE_PREFIX + roleName + DOES_NOT_EXIST));
        for (Map<String, Object> row : backend.readAll(UserStoreBackend.PRIVILEGES)) {
            if (role.getId().toString().equals(row.get(COL_ROLE_ID))
                    && action.name().equals(row.get(COL_ACTION))
                    && tableName.equals(row.get(COL_TABLE_NAME))
                    && encodedColumns.equals(ColumnPrivilege.decodeColumns(row.get(COL_COLUMNS)).stream()
                            .sorted().collect(java.util.stream.Collectors.joining(",")))) {
                return;
            }
        }
        Map<String, Object> grant = new LinkedHashMap<>();
        grant.put("ID", UUID.randomUUID().toString());
        grant.put(COL_ROLE_ID, role.getId().toString());
        grant.put(COL_ACTION, action.name());
        grant.put(COL_TABLE_NAME, tableName);
        grant.put(COL_COLUMNS, encodedColumns);
        backend.appendRow(UserStoreBackend.PRIVILEGES, grant);
        bumpChangeCounter();
    }

    /**
     * Revokes a privilege from a role. Revoking a non-existent privilege
     * is a no-op.
     *
     * @throws RoleNotFoundException when the role does not exist
     * @throws IllegalArgumentException when action or table name is null/empty
     */
    public void revokePrivilege(String roleName, Privilege.Action action, String tableName) {
        revokePrivilege(roleName, action, tableName, List.of());
    }

    /** Revokes a privilege scoped to the given columns (prompt4 #122). */
    public void revokePrivilege(String roleName, Privilege.Action action, String tableName,
                                Collection<String> columns) {
        requireName(roleName, "Role");
        if (action == null) {
            throw new IllegalArgumentException("Action must not be null");
        }
        if (tableName == null) {
            tableName = "";
        }
        String encodedColumns = new ColumnPrivilege(action, tableName, columns == null ? null : new java.util.TreeSet<>(columns)).encodedColumns();
        Role role = findRole(roleName)
                .orElseThrow(() -> new RoleNotFoundException(ROLE_PREFIX + roleName + DOES_NOT_EXIST));
        List<Map<String, Object>> privileges = backend.readAll(UserStoreBackend.PRIVILEGES);
        for (Map<String, Object> row : privileges) {
            if (!matchesGrant(row, role, action, tableName)) {
                continue;
            }
            boolean revoked = columns.isEmpty()
                    ? revokeExactGrant(row, encodedColumns)
                    : revokeColumnScopedGrant(row, columns);
            if (revoked) {
                return;
            }
        }
    }

    private static boolean matchesGrant(Map<String, Object> row, Role role,
                                        Privilege.Action action, String tableName) {
        return role.getId().toString().equals(row.get(COL_ROLE_ID))
                && action.name().equals(row.get(COL_ACTION))
                && tableName.equals(row.get(COL_TABLE_NAME));
    }

    private boolean revokeExactGrant(Map<String, Object> row, String encodedColumns) {
        if (!encodedColumns.equals(ColumnPrivilege.decodeColumns(row.get(COL_COLUMNS)).stream()
                .sorted().collect(java.util.stream.Collectors.joining(",")))) {
            return false;
        }
        backend.deleteRow(UserStoreBackend.PRIVILEGES, row.get("ID").toString());
        bumpChangeCounter();
        return true;
    }

    private boolean revokeColumnScopedGrant(Map<String, Object> row, Collection<String> columns) {
        // Column-scoped revoke removes just those columns from an
        // existing grant, deleting it when nothing is left (prompt4 #122).
        java.util.Set<String> remaining = ColumnPrivilege.decodeColumns(row.get(COL_COLUMNS));
        if (remaining.isEmpty() || !remaining.containsAll(columns)) {
            return false;
        }
        remaining.removeAll(columns);
        if (remaining.isEmpty()) {
            backend.deleteRow(UserStoreBackend.PRIVILEGES, row.get("ID").toString());
        } else {
            Map<String, Object> updated = new LinkedHashMap<>(row);
            updated.put(COL_COLUMNS, String.join(",", remaining));
            backend.updateRow(UserStoreBackend.PRIVILEGES, updated);
        }
        bumpChangeCounter();
        return true;
    }

    /**
     * Returns every privilege granted to the role; empty for unknown roles.
     */
    public List<Privilege> privilegesOfRole(String roleName) {
        Optional<Role> role = findRole(roleName);
        if (role.isEmpty()) {
            return List.of();
        }
        String roleId = role.get().getId().toString();
        List<Privilege> privileges = new ArrayList<>();
        for (Map<String, Object> row : backend.readAll(UserStoreBackend.PRIVILEGES)) {
            if (!roleId.equals(row.get(COL_ROLE_ID))) {
                continue;
            }
            Privilege.Action action = Privilege.Action.valueOf(String.valueOf(row.get(COL_ACTION)));
            String tableName = String.valueOf(row.get(COL_TABLE_NAME));
            privileges.add(new Privilege(UUID.randomUUID(), roleName, action, tableName,
                    ColumnPrivilege.decodeColumns(row.get(COL_COLUMNS))));
        }
        return privileges;
    }

    /**
     * Ensures the admin role exists and has ADMIN privilege DB-wide,
     * and the admin user has the admin role (prompt4 #32). Idempotent.
     */
    public synchronized void ensureAdminPrivileges() {
        // Ensure admin role exists
        Optional<Role> adminRole = findRole(ADMIN_NAME);
        if (adminRole.isEmpty()) {
            createRole(ADMIN_NAME);
        }
        
        // Grant ADMIN privilege to admin role (DB-wide)
        grantPrivilege(ADMIN_NAME, Privilege.Action.ADMIN, "");
        
        // Ensure admin user has admin role
        Optional<User> adminUser = findUser(ADMIN_NAME);
        if (adminUser.isPresent()) {
            grantRoleToUser(ADMIN_NAME, ADMIN_NAME);
        }
    }

    /* ------------------------------------------------------------------ */
    /*  Row encoding — all values are Strings for storage-format safety   */
    /* ------------------------------------------------------------------ */

    static Map<String, Object> userRow(User user) {
        Map<String, Object> row = new LinkedHashMap<>();
        row.put("ID", user.getId().toString());
        row.put("NAME", user.getName());
        row.put("PASSWORD_HASH", user.getPasswordHash());
        row.put(COL_CREATED_AT, user.getCreatedAt().toString());
        return row;
    }

    static Map<String, Object> roleRow(Role role) {
        Map<String, Object> row = new LinkedHashMap<>();
        row.put("ID", role.getId().toString());
        row.put("NAME", role.getName());
        row.put(COL_CREATED_AT, role.getCreatedAt().toString());
        row.put("BYPASSRLS", role.isBypassRls() ? "1" : "0");
        return row;
    }

    static User userFromRow(Map<String, Object> row) {
        return new User(
                UUID.fromString(String.valueOf(row.get("ID"))),
                String.valueOf(row.get("NAME")),
                String.valueOf(row.get("PASSWORD_HASH")),
                LocalDateTime.parse(String.valueOf(row.get(COL_CREATED_AT))));
    }

    static Role roleFromRow(Map<String, Object> row) {
        String attribute = String.valueOf(row.get("BYPASSRLS"));
        return new Role(
                UUID.fromString(String.valueOf(row.get("ID"))),
                String.valueOf(row.get("NAME")),
                LocalDateTime.parse(String.valueOf(row.get(COL_CREATED_AT))),
                "1".equals(attribute) || Boolean.parseBoolean(attribute));
    }

    private static void requireName(String name, String kind) {
        if (name == null || name.isBlank()) {
            throw new IllegalArgumentException(kind + " name must not be blank");
        }
    }
}
