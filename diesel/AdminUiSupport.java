package diesel;

import com.google.gson.JsonArray;
import com.google.gson.JsonNull;
import com.google.gson.JsonObject;

import diesel.bulk.BulkBatchCommitter;
import diesel.bulk.BulkErrorHandler;
import diesel.bulk.BulkProgressReporter;
import diesel.backup.BackupJob;
import diesel.constraint.ForeignKeyConstraint;
import diesel.observability.AdminApi;
import diesel.observability.MetricsRegistry;
import diesel.observability.PlanNode;
import diesel.security.AccessDeniedException;
import diesel.security.AuthException;
import diesel.security.Authenticator;
import diesel.security.Authorizer;
import diesel.security.Privilege;
import diesel.security.Role;
import diesel.security.Session;
import diesel.security.User;

import java.time.Instant;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.Deque;
import java.util.EnumSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.function.Supplier;
import java.util.regex.Pattern;

public final class AdminUiSupport implements AdminApi {

    private static final int HISTORY_LIMIT = 100;

    private static final String AUTH_REQUIRED = "Authentication required";
    private static final String KEY_STATUS = "status";
    private static final String KEY_ROW_COUNT = "rowCount";
    private static final String KEY_COLUMNS = "columns";
    private static final String KEY_ERROR = "error";
    private static final String KEY_ROLES = "roles";
    private static final String KEY_DURATION_MS = "durationMs";
    private static final String KEY_NAME = "name";
    private static final String KEY_ROWS = "rows";
    private static final String KEY_OK = "ok";
    private static final String EMPTY_TEXT = "";
    private static final Pattern SAFE_NAME = Pattern.compile("[A-Za-z_][A-Za-z0-9_]*");
    private static final Map<Class<?>, String> SQL_TYPES = Map.ofEntries(
            Map.entry(String.class, "STRING"),
            Map.entry(Integer.class, "INTEGER"), Map.entry(int.class, "INTEGER"),
            Map.entry(Long.class, "LONG"), Map.entry(long.class, "LONG"),
            Map.entry(Boolean.class, "BOOLEAN"), Map.entry(boolean.class, "BOOLEAN"),
            Map.entry(Double.class, "DOUBLE"), Map.entry(double.class, "DOUBLE"),
            Map.entry(Float.class, "FLOAT"), Map.entry(float.class, "FLOAT"),
            Map.entry(java.math.BigDecimal.class, "BIGDECIMAL"),
            Map.entry(java.time.LocalDate.class, "DATE"),
            Map.entry(java.util.UUID.class, "UUID"));

    private final Database database;
    private final Authenticator authenticator;
    private final Authorizer authorizer;
    private final BackupJob backupJob;
    private final ReplicationCoordinator replicationCoordinator;
    private final Deque<JsonObject> queryHistory = new ArrayDeque<>();
    private volatile Supplier<JsonObject> replicationStatusOverride;

    private AdminUiSupport(Database database, Authenticator authenticator,
                           ReplicationCoordinator replicationCoordinator) {
        this.database = database;
        this.authenticator = authenticator;
        this.authorizer = new Authorizer(database.getUserStore());
        this.backupJob = new BackupJob(database.getDataDir());
        this.replicationCoordinator = replicationCoordinator;
    }

    public static AdminUiSupport forDatabase(Database database, Authenticator authenticator) {
        return forDatabase(database, authenticator, null);
    }

    public static AdminUiSupport forDatabase(Database database, Authenticator authenticator,
                                             ReplicationCoordinator replicationCoordinator) {
        return new AdminUiSupport(database, authenticator, replicationCoordinator);
    }

    /** Overrides the replication status payload (used by admin UI tests). */
    public AdminUiSupport withReplicationStatus(Supplier<JsonObject> status) {
        this.replicationStatusOverride = status;
        return this;
    }

    @Override
    public JsonObject login(String userName, String password) {
        Session session;
        try {
            session = authenticator.authenticate(userName, password);
        } catch (AuthException e) {
            return null;
        }
        JsonObject body = new JsonObject();
        body.addProperty("token", session.getToken().getId().toString());
        body.addProperty("userName", session.getUserName());
        body.addProperty("mustChangePassword", session.isMustChangePassword());
        JsonArray roles = new JsonArray();
        List<Role> assigned = authenticator.getUserStore().rolesOfUser(session.getUserName());
        if (assigned != null) {
            for (Role role : assigned) {
                roles.add(role.getName());
            }
        }
        body.add(KEY_ROLES, roles);
        return body;
    }

    @Override
    public Access check(String token, String tableName) {
        UUID tokenId;
        try {
            tokenId = UUID.fromString(token == null ? EMPTY_TEXT : token);
        } catch (IllegalArgumentException e) {
            return Access.UNAUTHENTICATED;
        }
        Session session = authenticator.findSession(tokenId).orElse(null);
        if (session == null) {
            return Access.UNAUTHENTICATED;
        }
        if (session.isMustChangePassword()) {
            return Access.FORBIDDEN;
        }
        try {
            authorizer.checkAny(session, EnumSet.of(Privilege.Action.SELECT, Privilege.Action.ADMIN),
                    tableName == null ? EMPTY_TEXT : tableName);
        } catch (AccessDeniedException e) {
            return Access.FORBIDDEN;
        }
        return Access.OK;
    }

    @Override
    public JsonArray tables() {
        List<String> names = new ArrayList<>();
        for (Table table : database.getTables()) {
            if (!table.getName().startsWith("DIESEL_")) {
                names.add(table.getName());
            }
        }
        names.sort(Comparator.naturalOrder());
        JsonArray body = new JsonArray();
        for (String name : names) {
            body.add(name);
        }
        return body;
    }

    @Override
    public JsonObject schema(String tableName) {
        Table table = tableName == null ? null : database.findTable(tableName);
        if (table == null) {
            return null;
        }
        JsonObject body = new JsonObject();
        body.addProperty("table", table.getName());
        body.add(KEY_COLUMNS, schemaColumns(table));
        body.add("indexes", schemaIndexes(table));
        body.add("foreignKeys", schemaForeignKeys(table));
        return body;
    }

    private static JsonArray schemaColumns(Table table) {
        JsonArray columns = new JsonArray();
        Set<String> notNull = table.getNotNullColumns();
        for (String column : table.getColumns()) {
            JsonObject entry = new JsonObject();
            entry.addProperty(KEY_NAME, column);
            entry.addProperty("type", sqlType(table.getColumnTypes().get(column)));
            entry.addProperty("primaryKey", column.equals(table.getPrimaryKeyColumn()));
            entry.addProperty("nullable", !notNull.contains(column));
            columns.add(entry);
        }
        return columns;
    }

    private static JsonArray schemaIndexes(Table table) {
        JsonArray indexes = new JsonArray();
        Map<String, String> definitions = table.getIndexDefinitions();
        for (Map.Entry<String, String> definition : definitions.entrySet()) {
            JsonObject entry = new JsonObject();
            entry.addProperty(KEY_NAME, definition.getKey());
            entry.addProperty("type", definition.getValue());
            entry.add(KEY_COLUMNS, schemaIndexColumns(table, definition.getKey()));
            entry.addProperty("unique", definition.getValue().contains("UNIQUE"));
            indexes.add(entry);
        }
        return indexes;
    }

    private static JsonArray schemaIndexColumns(Table table, String indexName) {
        JsonArray indexedColumns = new JsonArray();
        String column = indexColumn(table, indexName);
        if (column != null) {
            indexedColumns.add(column);
        }
        List<String> covered = table.getCoverColumnDefinitions().get(column);
        if (covered != null) {
            for (String cover : covered) {
                indexedColumns.add(cover);
            }
        }
        return indexedColumns;
    }

    private static JsonArray schemaForeignKeys(Table table) {
        JsonArray foreignKeys = new JsonArray();
        List<ForeignKeyConstraint> constraints = table.getForeignKeys();
        if (constraints != null) {
            for (ForeignKeyConstraint constraint : constraints) {
                JsonObject entry = new JsonObject();
                entry.addProperty(KEY_NAME, constraint.getName());
                entry.addProperty("column", constraint.getChildColumn());
                entry.addProperty("parentTable", constraint.getParentTable());
                entry.addProperty("parentColumn", constraint.getParentColumn());
                entry.addProperty("onDelete", String.valueOf(constraint.getOnDelete()));
                entry.addProperty("onUpdate", String.valueOf(constraint.getOnUpdate()));
                foreignKeys.add(entry);
            }
        }
        return foreignKeys;
    }

    @Override
    public JsonObject query(String token, String sql) {
        Session session = authenticated(token);
        if (session == null || session.isMustChangePassword()) {
            return error(AUTH_REQUIRED);
        }
        if (sql == null || sql.isBlank()) {
            return error("Missing sql parameter");
        }
        long start = System.nanoTime();
        JsonObject body = runQuery(sql, session);
        double durationMs = (System.nanoTime() - start) / 1_000_000.0;
        body.addProperty(KEY_DURATION_MS, durationMs);
        recordAuditEvent("query", sql, body.has(KEY_ERROR) ? KEY_ERROR : body.get(KEY_STATUS).getAsString(),
                body.has(KEY_ROW_COUNT) ? body.get(KEY_ROW_COUNT).getAsInt() : 0, durationMs);
        return body;
    }

    private JsonObject runQuery(String sql, Session session) {
        try {
            Object result = database.executeQuery(sql, null, session);
            if (result instanceof String text && text.startsWith(ErrorMessages.ERROR_PREFIX)) {
                return error(text);
            }
            return shape(result);
        } catch (RuntimeException e) {
            return error(e.getMessage() == null ? "Query failed" : e.getMessage());
        }
    }

    @Override
    public JsonObject explain(String token, String sql) {
        Session session = authenticated(token);
        if (session == null || session.isMustChangePassword()) {
            return error(AUTH_REQUIRED);
        }
        if (sql == null || sql.isBlank()) {
            return error("Missing sql parameter");
        }
        String statement = sql.strip();
        if (!statement.regionMatches(true, 0, "EXPLAIN", 0, 7)) {
            statement = "EXPLAIN " + statement;
        }
        long start = System.nanoTime();
        Object result;
        try {
            result = database.executeQuery(statement, null, session);
        } catch (RuntimeException e) {
            return error(e.getMessage() == null ? "Explain failed" : e.getMessage());
        }
        if (!(result instanceof String text) || text.startsWith(ErrorMessages.ERROR_PREFIX)) {
            return error("Explain returned no plan");
        }
        PlanNode tree = PlanNode.parse(text);
        double durationMs = (System.nanoTime() - start) / 1_000_000.0;
        JsonObject body = new JsonObject();
        body.add("tree", tree.toJson());
        body.addProperty("text", text);
        body.addProperty("nodeCount", tree.nodeCount());
        body.addProperty(KEY_DURATION_MS, durationMs);
        recordAuditEvent("explain", sql, KEY_OK, tree.nodeCount(), durationMs);
        return body;
    }

    @Override
    public JsonObject history(String token) {
        Session session = authenticated(token);
        if (session == null || session.isMustChangePassword()) {
            return error(AUTH_REQUIRED);
        }
        JsonArray entries = new JsonArray();
        synchronized (queryHistory) {
            for (JsonObject entry : queryHistory) {
                entries.add(entry.deepCopy());
            }
        }
        JsonObject body = new JsonObject();
        body.add("entries", entries);
        body.addProperty("count", entries.size());
        return body;
    }

    @Override
    public JsonObject users() {
        JsonObject body = new JsonObject();
        JsonArray users = new JsonArray();
        for (User user : database.getUserStore().allUsers()) {
            JsonObject entry = new JsonObject();
            entry.addProperty(KEY_NAME, user.getName());
            entry.addProperty("createdAt", String.valueOf(user.getCreatedAt()));
            JsonArray roles = new JsonArray();
            for (Role role : database.getUserStore().rolesOfUser(user.getName())) {
                roles.add(role.getName());
            }
            entry.add(KEY_ROLES, roles);
            users.add(entry);
        }
        body.add("users", users);
        JsonArray roles = new JsonArray();
        for (Role role : database.getUserStore().allRoles()) {
            JsonObject entry = new JsonObject();
            entry.addProperty(KEY_NAME, role.getName());
            entry.addProperty("bypassRls", role.isBypassRls());
            roles.add(entry);
        }
        body.add(KEY_ROLES, roles);
        return body;
    }

    @Override
    public JsonObject createUser(String token, String userName, String password, String roles) {
        Session session = adminSession(token);
        if (session == null) {
            return error(AUTH_REQUIRED);
        }
        if (!safeName(userName) || password == null || password.isBlank() || password.contains("'")) {
            return error("Invalid user name or password");
        }
        try {
            executeAdmin("CREATE USER " + userName + " PASSWORD '" + password + "'", session);
            JsonObject grantError = grantRoles(userName, roles, session);
            if (grantError != null) {
                return grantError;
            }
        } catch (RuntimeException e) {
            return error(e.getMessage() == null ? "User creation failed" : e.getMessage());
        }
        return ok(KEY_NAME, userName);
    }

    private JsonObject grantRoles(String userName, String roles, Session session) {
        if (roles == null || roles.isBlank()) {
            return null;
        }
        for (String role : roles.split(",")) {
            String name = role.trim();
            if (!safeName(name)) {
                return error("Invalid role name: " + name);
            }
            executeAdmin("GRANT " + name + " TO " + userName, session);
        }
        return null;
    }

    @Override
    public JsonObject deleteUser(String token, String userName) {
        Session session = adminSession(token);
        if (session == null) {
            return error(AUTH_REQUIRED);
        }
        if (!safeName(userName)) {
            return error("Invalid user name");
        }
        try {
            executeAdmin("DROP USER " + userName, session);
        } catch (RuntimeException e) {
            return error(e.getMessage() == null ? "User deletion failed" : e.getMessage());
        }
        return ok(KEY_NAME, userName);
    }

    @Override
    public JsonObject createRole(String token, String roleName) {
        Session session = adminSession(token);
        if (session == null) {
            return error(AUTH_REQUIRED);
        }
        if (!safeName(roleName)) {
            return error("Invalid role name");
        }
        try {
            executeAdmin("CREATE ROLE " + roleName, session);
        } catch (RuntimeException e) {
            return error(e.getMessage() == null ? "Role creation failed" : e.getMessage());
        }
        return ok(KEY_NAME, roleName);
    }

    @Override
    public JsonObject deleteRole(String token, String roleName) {
        Session session = adminSession(token);
        if (session == null) {
            return error(AUTH_REQUIRED);
        }
        if (!safeName(roleName)) {
            return error("Invalid role name");
        }
        try {
            executeAdmin("DROP ROLE " + roleName, session);
        } catch (RuntimeException e) {
            return error(e.getMessage() == null ? "Role deletion failed" : e.getMessage());
        }
        return ok(KEY_NAME, roleName);
    }

    @Override
    public JsonObject backupStart(String token, String backupDir) {
        if (adminSession(token) == null) {
            return error(AUTH_REQUIRED);
        }
        String target = backupDir == null || backupDir.isBlank()
                ? ConfigLoader.getString("backup.dir", "data/backups") : backupDir;
        if (!backupJob.start(target)) {
            return error("Backup already running");
        }
        return backupStatus(token);
    }

    @Override
    public JsonObject backupStatus(String token) {
        JsonObject body = new JsonObject();
        body.addProperty(KEY_STATUS, backupJob.status().name());
        body.addProperty("progress", backupJob.progress());
        body.addProperty("backupDir", backupJob.backupDir());
        body.addProperty("startedAt", String.valueOf(backupJob.startedAt()));
        body.addProperty("finishedAt", String.valueOf(backupJob.finishedAt()));
        if (backupJob.error() != null) {
            body.addProperty(KEY_ERROR, backupJob.error());
        }
        JsonArray steps = new JsonArray();
        for (String step : backupJob.steps()) {
            steps.add(step);
        }
        body.add("steps", steps);
        return body;
    }

    @Override
    public JsonObject bulkStatus(String token) {
        BulkProgressReporter.Snapshot snapshot = BulkProgressReporter.last();
        JsonObject body = new JsonObject();
        body.addProperty("state", snapshot.state);
        body.addProperty("rowsTotal", snapshot.rowsTotal);
        body.addProperty("rowsLoaded", snapshot.rowsLoaded);
        body.addProperty("rowsSkipped", BulkErrorHandler.lastSkipped());
        body.addProperty("progressPercent", snapshot.percent);
        body.addProperty("batchCommits", BulkBatchCommitter.lastCommitCount());
        if (snapshot.lastError != null) {
            body.addProperty("lastError", snapshot.lastError);
        }
        String report = BulkErrorHandler.lastReport();
        if (report != null && !report.isEmpty()) {
            body.addProperty("badRows", report);
        }
        return body;
    }

    @Override
    public JsonObject replication(String token) {
        if (replicationStatusOverride != null) {
            return replicationStatusOverride.get();
        }
        JsonObject body = new JsonObject();
        String role = ConfigLoader.getReplicationRole();
        body.addProperty("role", role);
        String configuredMode = ConfigLoader.getSynchronousCommit().toUpperCase(Locale.ROOT);
        SyncReplicationCoordinator sync = database.getSyncReplicationCoordinator();
        body.addProperty("syncMode", sync == null ? configuredMode : sync.getSyncMode().name());
        boolean connected = replicationCoordinator != null && replicationCoordinator.isConnected();
        body.addProperty("connected", connected);
        long appliedLsn = 0;
        long receivedEntries = 0;
        if (replicationCoordinator != null && "standby".equals(role)) {
            try {
                receivedEntries = replicationCoordinator.getReceiver().getReceivedEntries();
                appliedLsn = replicationCoordinator.getApplier().getAppliedLsn();
            } catch (IllegalStateException ignored) {
                // Role changed after startup; the status stays at its defaults.
            }
        }
        body.addProperty("appliedLsn", appliedLsn);
        body.addProperty("receivedEntries", receivedEntries);
        long currentLsn = 0;
        try {
            currentLsn = database.getCurrentWALLSN();
        } catch (RuntimeException ignored) {
            // WAL disabled: no byte lag can be derived.
        }
        body.addProperty("lagBytes", Math.max(0L, currentLsn - appliedLsn));
        var walLag = MetricsRegistry.getInstance().getGauge(MetricsRegistry.WAL_LAG_MS);
        body.addProperty("lagMs", walLag == null ? 0.0 : walLag.getValue());
        return body;
    }

    private Session adminSession(String token) {
        Session session = authenticated(token);
        if (session == null || session.isMustChangePassword()) {
            return null;
        }
        try {
            authorizer.check(session, Privilege.Action.ADMIN, EMPTY_TEXT);
        } catch (AccessDeniedException e) {
            return null;
        }
        return session;
    }

    private void executeAdmin(String sql, Session session) {
        Object result = database.executeQuery(sql, null, session);
        if (result instanceof String text && text.startsWith(ErrorMessages.ERROR_PREFIX)) {
            throw new IllegalStateException(text);
        }
    }

    private static boolean safeName(String name) {
        return name != null && SAFE_NAME.matcher(name).matches();
    }

    private static JsonObject ok(String field, String value) {
        JsonObject body = new JsonObject();
        body.addProperty(KEY_OK, true);
        body.addProperty(field, value);
        return body;
    }

    private Session authenticated(String token) {
        UUID tokenId;
        try {
            tokenId = UUID.fromString(token == null ? EMPTY_TEXT : token);
        } catch (IllegalArgumentException e) {
            return null;
        }
        return authenticator.findSession(tokenId).orElse(null);
    }

    private void recordAuditEvent(String type, String sql, String status, int rows, double durationMs) {
        JsonObject entry = new JsonObject();
        entry.addProperty("type", type);
        entry.addProperty("sql", sql);
        entry.addProperty(KEY_STATUS, status);
        entry.addProperty(KEY_ROW_COUNT, rows);
        entry.addProperty(KEY_DURATION_MS, durationMs);
        entry.addProperty("timestamp", Instant.now().toString());
        synchronized (queryHistory) {
            if (queryHistory.size() >= HISTORY_LIMIT) {
                queryHistory.removeLast();
            }
            queryHistory.addFirst(entry);
        }
    }

    private static JsonObject error(String message) {
        JsonObject body = new JsonObject();
        body.addProperty(KEY_ERROR, message);
        return body;
    }

    private static JsonObject shape(Object result) {
        JsonObject body = new JsonObject();
        JsonArray columns = new JsonArray();
        JsonArray rows = new JsonArray();
        if (result == null) {
            body.addProperty(KEY_STATUS, KEY_OK);
            body.add(KEY_COLUMNS, columns);
            body.add(KEY_ROWS, rows);
            body.addProperty(KEY_ROW_COUNT, 0);
            return body;
        }
        switch (result) {
            case List<?> list -> {
                body.addProperty(KEY_STATUS, KEY_ROWS);
                shapeRows(list, columns, rows);
            }
            case Map<?, ?> map -> {
                body.addProperty(KEY_STATUS, KEY_ROWS);
                shapeMap(map, columns, rows);
            }
            default -> {
                body.addProperty(KEY_STATUS, "scalar");
                shapeScalar(result, columns, rows);
            }
        }
        body.add(KEY_COLUMNS, columns);
        body.add(KEY_ROWS, rows);
        body.addProperty(KEY_ROW_COUNT, rows.size());
        return body;
    }

    private static void shapeRows(List<?> list, JsonArray columns, JsonArray rows) {
        if (list.isEmpty() || !(list.get(0) instanceof Map<?, ?> first)) {
            return;
        }
        List<String> names = collectColumnNames(first, columns);
        for (Object item : list) {
            if (item instanceof Map<?, ?> row) {
                shapeRowValues(row, names, rows);
            }
        }
    }

    private static List<String> collectColumnNames(Map<?, ?> first, JsonArray columns) {
        List<String> names = new ArrayList<>();
        for (Object name : first.keySet()) {
            names.add(String.valueOf(name));
            columns.add(String.valueOf(name));
        }
        return names;
    }

    private static void shapeRowValues(Map<?, ?> row, List<String> names, JsonArray rows) {
        JsonArray values = new JsonArray();
        for (String name : names) {
            addValue(values, row.get(name));
        }
        rows.add(values);
    }

    private static void shapeMap(Map<?, ?> map, JsonArray columns, JsonArray rows) {
        JsonArray values = new JsonArray();
        for (Map.Entry<?, ?> entry : map.entrySet()) {
            columns.add(String.valueOf(entry.getKey()));
            addValue(values, entry.getValue());
        }
        rows.add(values);
    }

    private static void shapeScalar(Object result, JsonArray columns, JsonArray rows) {
        columns.add("result");
        JsonArray values = new JsonArray();
        addValue(values, result);
        rows.add(values);
    }

    private static void addValue(JsonArray values, Object value) {
        if (value == null) {
            values.add(JsonNull.INSTANCE);
        } else if (value instanceof Number number) {
            values.add(number);
        } else if (value instanceof Boolean bool) {
            values.add(bool);
        } else {
            values.add(String.valueOf(value));
        }
    }

    @Override
    public void logout(String token) {
        if (token == null) {
            return;
        }
        try {
            authenticator.invalidate(authenticator.findSession(UUID.fromString(token))
                    .map(session -> session.getToken()).orElse(null));
        } catch (IllegalArgumentException ignored) {
            // intentionally empty: invalid or expired token is already logged out
        }
    }

    private static String indexColumn(Table table, String indexName) {
        if (table.getColumns().contains(indexName)) {
            return indexName;
        }
        for (String column : table.getColumns()) {
            if (table.getIndexes().containsKey(column)) {
                return column;
            }
        }
        return null;
    }

    private static String sqlType(Class<?> type) {
        if (type == null) {
            return "UNKNOWN";
        }
        return SQL_TYPES.getOrDefault(type, type.getSimpleName().toUpperCase(Locale.ROOT));
    }
}
