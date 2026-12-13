package diesel;

import com.google.gson.JsonArray;
import com.google.gson.JsonObject;

import diesel.constraint.ForeignKeyConstraint;
import diesel.observability.AdminApi;
import diesel.security.AccessDeniedException;
import diesel.security.AuthException;
import diesel.security.Authenticator;
import diesel.security.Authorizer;
import diesel.security.Privilege;
import diesel.security.Role;
import diesel.security.Session;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.EnumSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

public final class AdminUiSupport implements AdminApi {

    private final Database database;
    private final Authenticator authenticator;
    private final Authorizer authorizer;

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
