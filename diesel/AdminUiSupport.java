package diesel;

import com.google.gson.JsonArray;
import com.google.gson.JsonNull;
import com.google.gson.JsonObject;

import diesel.constraint.ForeignKeyConstraint;
import diesel.observability.AdminApi;
import diesel.observability.PlanNode;
import diesel.security.AccessDeniedException;
import diesel.security.AuthException;
import diesel.security.Authenticator;
import diesel.security.Authorizer;
import diesel.security.Privilege;
import diesel.security.Role;
import diesel.security.Session;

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

public final class AdminUiSupport implements AdminApi {

    private static final int HISTORY_LIMIT = 100;

    private final Database database;
    private final Authenticator authenticator;
    private final Authorizer authorizer;
    private final Deque<JsonObject> queryHistory = new ArrayDeque<>();

    private AdminUiSupport(Database database, Authenticator authenticator) {
        this.database = database;
        this.authenticator = authenticator;
        this.authorizer = new Authorizer(database.getUserStore());
    }

    public static AdminUiSupport forDatabase(Database database, Authenticator authenticator) {
        return new AdminUiSupport(database, authenticator);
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
        body.add("roles", roles);
        return body;
    }

    @Override
    public Access check(String token, String tableName) {
        UUID tokenId;
        try {
            tokenId = UUID.fromString(token == null ? "" : token);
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
                    tableName == null ? "" : tableName);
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

        JsonArray columns = new JsonArray();
        Set<String> notNull = table.getNotNullColumns();
        for (String column : table.getColumns()) {
            JsonObject entry = new JsonObject();
            entry.addProperty("name", column);
            entry.addProperty("type", sqlType(table.getColumnTypes().get(column)));
            entry.addProperty("primaryKey", column.equals(table.getPrimaryKeyColumn()));
            entry.addProperty("nullable", !notNull.contains(column));
            columns.add(entry);
        }
        body.add("columns", columns);

        JsonArray indexes = new JsonArray();
        Map<String, String> definitions = table.getIndexDefinitions();
        for (Map.Entry<String, String> definition : definitions.entrySet()) {
            JsonObject entry = new JsonObject();
            entry.addProperty("name", definition.getKey());
            entry.addProperty("type", definition.getValue());
            String column = indexColumn(table, definition.getKey());
            JsonArray indexedColumns = new JsonArray();
            if (column != null) {
                indexedColumns.add(column);
            }
            List<String> covered = table.getCoverColumnDefinitions().get(column);
            if (covered != null) {
                for (String cover : covered) {
                    indexedColumns.add(cover);
                }
            }
            entry.add("columns", indexedColumns);
            entry.addProperty("unique", definition.getValue().contains("UNIQUE"));
            indexes.add(entry);
        }
        body.add("indexes", indexes);

        JsonArray foreignKeys = new JsonArray();
        List<ForeignKeyConstraint> constraints = table.getForeignKeys();
        if (constraints != null) {
            for (ForeignKeyConstraint constraint : constraints) {
                JsonObject entry = new JsonObject();
                entry.addProperty("name", constraint.getName());
                entry.addProperty("column", constraint.getChildColumn());
                entry.addProperty("parentTable", constraint.getParentTable());
                entry.addProperty("parentColumn", constraint.getParentColumn());
                entry.addProperty("onDelete", String.valueOf(constraint.getOnDelete()));
                entry.addProperty("onUpdate", String.valueOf(constraint.getOnUpdate()));
                foreignKeys.add(entry);
            }
        }
        body.add("foreignKeys", foreignKeys);
        return body;
    }

    @Override
    public JsonObject query(String token, String sql) {
        Session session = authenticated(token);
        if (session == null || session.isMustChangePassword()) {
            return error("Authentication required");
        }
        if (sql == null || sql.isBlank()) {
            return error("Missing sql parameter");
        }
        long start = System.nanoTime();
        JsonObject body;
        try {
            Object result = database.executeQuery(sql, null, session);
            if (result instanceof String text && text.startsWith(ErrorMessages.ERROR_PREFIX)) {
                body = error(text);
            } else {
                body = shape(result);
            }
        } catch (RuntimeException e) {
            body = error(e.getMessage() == null ? "Query failed" : e.getMessage());
        }
        double durationMs = (System.nanoTime() - start) / 1_000_000.0;
        body.addProperty("durationMs", durationMs);
        record("query", sql, body.has("error") ? "error" : body.get("status").getAsString(),
                body.has("rowCount") ? body.get("rowCount").getAsInt() : 0, durationMs);
        return body;
    }

    @Override
    public JsonObject explain(String token, String sql) {
        Session session = authenticated(token);
        if (session == null || session.isMustChangePassword()) {
            return error("Authentication required");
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
        body.addProperty("durationMs", durationMs);
        record("explain", sql, "ok", tree.nodeCount(), durationMs);
        return body;
    }

    @Override
    public JsonObject history(String token) {
        Session session = authenticated(token);
        if (session == null || session.isMustChangePassword()) {
            return error("Authentication required");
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

    private Session authenticated(String token) {
        UUID tokenId;
        try {
            tokenId = UUID.fromString(token == null ? "" : token);
        } catch (IllegalArgumentException e) {
            return null;
        }
        return authenticator.findSession(tokenId).orElse(null);
    }

    private void record(String type, String sql, String status, int rows, double durationMs) {
        JsonObject entry = new JsonObject();
        entry.addProperty("type", type);
        entry.addProperty("sql", sql);
        entry.addProperty("status", status);
        entry.addProperty("rowCount", rows);
        entry.addProperty("durationMs", durationMs);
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
        body.addProperty("error", message);
        return body;
    }

    private static JsonObject shape(Object result) {
        JsonObject body = new JsonObject();
        JsonArray columns = new JsonArray();
        JsonArray rows = new JsonArray();
        if (result == null) {
            body.addProperty("status", "ok");
            body.add("columns", columns);
            body.add("rows", rows);
            body.addProperty("rowCount", 0);
            return body;
        }
        if (result instanceof List<?> list) {
            body.addProperty("status", "rows");
            if (!list.isEmpty() && list.get(0) instanceof Map<?, ?> first) {
                List<String> names = new ArrayList<>();
                for (Object name : first.keySet()) {
                    names.add(String.valueOf(name));
                    columns.add(String.valueOf(name));
                }
                for (Object item : list) {
                    if (!(item instanceof Map<?, ?> row)) {
                        continue;
                    }
                    JsonArray values = new JsonArray();
                    for (String name : names) {
                        addValue(values, row.get(name));
                    }
                    rows.add(values);
                }
            }
        } else if (result instanceof Map<?, ?> map) {
            body.addProperty("status", "rows");
            JsonArray values = new JsonArray();
            for (Map.Entry<?, ?> entry : map.entrySet()) {
                columns.add(String.valueOf(entry.getKey()));
                addValue(values, entry.getValue());
            }
            rows.add(values);
        } else {
            body.addProperty("status", "scalar");
            columns.add("result");
            JsonArray values = new JsonArray();
            addValue(values, result);
            rows.add(values);
        }
        body.add("columns", columns);
        body.add("rows", rows);
        body.addProperty("rowCount", rows.size());
        return body;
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
        if (type == String.class) {
            return "STRING";
        }
        if (type == Integer.class || type == int.class) {
            return "INTEGER";
        }
        if (type == Long.class || type == long.class) {
            return "LONG";
        }
        if (type == Boolean.class || type == boolean.class) {
            return "BOOLEAN";
        }
        if (type == Double.class || type == double.class) {
            return "DOUBLE";
        }
        if (type == Float.class || type == float.class) {
            return "FLOAT";
        }
        if (type == java.math.BigDecimal.class) {
            return "BIGDECIMAL";
        }
        if (type == java.time.LocalDate.class) {
            return "DATE";
        }
        if (type == java.util.UUID.class) {
            return "UUID";
        }
        return type.getSimpleName().toUpperCase(Locale.ROOT);
    }
}
