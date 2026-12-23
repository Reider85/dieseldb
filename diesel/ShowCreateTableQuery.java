package diesel;

import diesel.materializedview.RefreshPolicy;
import diesel.storage.page.CatalogSchema;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * Query that returns the CREATE TABLE DDL statement for a specific table.
 */
class ShowCreateTableQuery implements Query<List<Map<String, Object>>> {

    private final String tableName;

    /**
     * Creates a new SHOW CREATE TABLE query.
     *
     * @param tableName the table name to get DDL for
     */
    public ShowCreateTableQuery(String tableName) {
        this.tableName = tableName;
    }

    @Override
    public List<Map<String, Object>> execute(Table table) {
        return execute(table.getDatabase(), -1);
    }
    
    @Override
    public List<Map<String, Object>> execute(Database database, long txid) {
        Table t = database.getTable(tableName);
        if (t == null) {
            throw new IllegalArgumentException("Table not found: " + tableName);
        }

        CatalogSchema catalogSchema = database.getCatalog().getTableSchema(tableName);
        String ddl;
        if (catalogSchema != null && catalogSchema.isMaterializedView()
                && catalogSchema.getMaterializedViewDefinition() != null) {
            StringBuilder builder = new StringBuilder("CREATE MATERIALIZED VIEW ").append(tableName);
            RefreshPolicy policy = RefreshPolicy.fromCatalog(catalogSchema.getMaterializedViewRefreshPolicy());
            if (policy == RefreshPolicy.ON_COMMIT) {
                builder.append(" REFRESH ON COMMIT");
            } else if (policy == RefreshPolicy.EVERY
                    && catalogSchema.getMaterializedViewRefreshInterval() != null) {
                builder.append(" REFRESH EVERY '").append(catalogSchema.getMaterializedViewRefreshInterval())
                        .append('\'');
            }
            ddl = builder.append(" AS ").append(catalogSchema.getMaterializedViewDefinition()).toString();
        } else {
            // Generate CREATE TABLE DDL
            ddl = generateCreateTableDdl(t);
        }
        
        // Return as list with "table" and "create_table" columns
        java.util.List<Map<String, Object>> results = new java.util.ArrayList<>();
        java.util.Map<String, Object> row = new java.util.HashMap<>();
        row.put("table", tableName);
        row.put("create_table", ddl);
        results.add(row);
        
        return results;
    }

    /**
     * Generates the CREATE TABLE DDL statement for the given table.
     *
     * @param table the table to generate DDL for
     * @return the CREATE TABLE statement
     */
    private String generateCreateTableDdl(Table table) {
        StringBuilder ddl = new StringBuilder();
        ddl.append("CREATE TABLE ").append(table.getName()).append(" (\n");
        for (String column : table.getColumns()) {
            appendColumn(ddl, table, column);
            ddl.append(",\n");
        }
        appendConstraints(ddl, table);
        ddl.append(")");
        return ddl.toString();
    }

    private void appendColumn(StringBuilder ddl, Table table, String column) {
        Class<?> type = table.getColumnTypes().get(column);
        ddl.append("    ").append(column).append(" ").append(resolveColumnTypeName(table, column, type));
        if (column.equals(table.getPrimaryKeyColumn())) {
            ddl.append(" PRIMARY KEY");
        }
        appendSequence(ddl, table, column);
        appendNotNullAndDefault(ddl, table, column);
    }

    private String resolveColumnTypeName(Table table, String column, Class<?> type) {
        String typeName = getSqlTypeName(type);
        if (type == diesel.types.EnumType.class) {
            String enumName = table.getDatabase() == null ? null
                    : table.getDatabase().getEnumColumnType(table.getName(), column);
            typeName = enumName == null ? SqlKeywords.TYPE_STRING : enumName;
        }
        if (type == diesel.types.BitType.class || type == diesel.types.BitVaryingType.class) {
            Table.BitWidth width = Table.bitWidth(table.getName(), column);
            if (width != null) {
                typeName += "(" + width.width() + ")";
            }
        }
        return typeName;
    }

    private void appendSequence(StringBuilder ddl, Table table, String column) {
        Map<String, Sequence> sequences = table.getSequences();
        if (sequences.containsKey(column)) {
            Sequence sequence = sequences.get(column);
            ddl.append(" SEQUENCE(").append(sequence.getName()).append(" ");
            ddl.append(sequence.getStartValue()).append(" ");
            ddl.append(sequence.getIncrement()).append(")");
        }
    }

    private void appendNotNullAndDefault(StringBuilder ddl, Table table, String column) {
        if (table.getNotNullColumns().contains(column)) {
            String name = table.getNotNullConstraintNames().get(column);
            if (name != null) {
                ddl.append(" CONSTRAINT ").append(name);
            }
            ddl.append(" NOT NULL");
        }
        String defaultExpression = table.getDefaultExpression(column);
        if (defaultExpression != null) {
            String name = table.getDefaultConstraintNames().get(column);
            if (name != null) {
                ddl.append(" CONSTRAINT ").append(name);
            }
            ddl.append(" DEFAULT ").append(defaultExpression);
        }
    }

    private void appendConstraints(StringBuilder ddl, Table table) {
        List<diesel.constraint.CheckConstraint> checks = table.getCheckConstraints();
        List<diesel.constraint.ForeignKeyConstraint> foreignKeys = table.getForeignKeys();
        if (!checks.isEmpty() || !foreignKeys.isEmpty()) {
            if (table.getColumns().size() > 0) {
                ddl.setLength(ddl.length() - 2);
            }
            ddl.append(",\n");
            int total = checks.size() + foreignKeys.size();
            int written = appendCheckConstraints(ddl, checks, total, 0);
            appendForeignKeyConstraints(ddl, foreignKeys, total, written);
        } else if (table.getColumns().size() > 0) {
            ddl.setLength(ddl.length() - 2);
            ddl.append("\n");
        }
    }

    private static int appendCheckConstraints(StringBuilder ddl,
                                              List<diesel.constraint.CheckConstraint> checks,
                                              int total, int written) {
        for (diesel.constraint.CheckConstraint constraint : checks) {
            ddl.append("    ");
            if (constraint.getName() != null) {
                ddl.append("CONSTRAINT ").append(constraint.getName()).append(' ');
            }
            ddl.append(constraint.describe());
            ddl.append(++written < total ? ",\n" : "\n");
        }
        return written;
    }

    private static int appendForeignKeyConstraints(StringBuilder ddl,
                                                   List<diesel.constraint.ForeignKeyConstraint> foreignKeys,
                                                   int total, int written) {
        for (diesel.constraint.ForeignKeyConstraint constraint : foreignKeys) {
            String name = constraint.getName();
            ddl.append("    ");
            if (name != null) {
                ddl.append("CONSTRAINT ").append(name).append(' ');
            }
            ddl.append(constraint.describe());
            if (!constraint.isValidated()) {
                ddl.append(" NOT VALID");
            }
            ddl.append(++written < total ? ",\n" : "\n");
        }
        return written;
    }

    /**
     * Converts Java type names to SQL type names.
     *
     * @param type the Java type class
     * @return the SQL type name
     */
    private static final Map<Class<?>, String> SQL_TYPE_NAMES = buildSqlTypeNames();

    private static Map<Class<?>, String> buildSqlTypeNames() {
        Map<Class<?>, String> names = new HashMap<>();
        names.put(diesel.types.JsonbType.class, "JSONB");
        names.put(diesel.types.ArrayType.class, SqlKeywords.TYPE_ARRAY);
        names.put(diesel.types.IntervalType.class, SqlKeywords.TYPE_INTERVAL);
        names.put(diesel.types.InetType.class, SqlKeywords.TYPE_INET);
        names.put(diesel.types.CidrType.class, SqlKeywords.TYPE_CIDR);
        names.put(diesel.types.BitType.class, SqlKeywords.TYPE_BIT);
        names.put(diesel.types.BitVaryingType.class, SqlKeywords.TYPE_BIT_VARYING);
        names.put(String.class, SqlKeywords.TYPE_STRING);
        names.put(Integer.class, "INTEGER");
        names.put(int.class, "INTEGER");
        names.put(Long.class, "LONG");
        names.put(long.class, "LONG");
        names.put(Short.class, "SHORT");
        names.put(short.class, "SHORT");
        names.put(Byte.class, "BYTE");
        names.put(byte.class, "BYTE");
        names.put(java.math.BigDecimal.class, "BIGDECIMAL");
        names.put(Float.class, "FLOAT");
        names.put(float.class, "FLOAT");
        names.put(Double.class, "DOUBLE");
        names.put(double.class, "DOUBLE");
        names.put(Character.class, "CHAR");
        names.put(char.class, "CHAR");
        names.put(java.util.UUID.class, "UUID");
        names.put(Boolean.class, "BOOLEAN");
        names.put(boolean.class, "BOOLEAN");
        names.put(java.time.LocalDate.class, "DATE");
        names.put(java.time.LocalDateTime.class, "DATETIME");
        names.put(java.time.Instant.class, "DATETIME_MS");
        return names;
    }

    private String getSqlTypeName(Class<?> type) {
        return SQL_TYPE_NAMES.getOrDefault(type, SqlKeywords.TYPE_STRING); // Default fallback
    }

    @Override
    public String toString() {
        return "SHOW CREATE TABLE " + tableName;
    }
}