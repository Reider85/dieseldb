package diesel;

import diesel.materializedview.RefreshPolicy;
import diesel.storage.page.CatalogSchema;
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
        
        // Add columns
        for (String column : table.getColumns()) {
            Class<?> type = table.getColumnTypes().get(column);
            String typeName = getSqlTypeName(type);
            if (type == diesel.types.EnumType.class) {
                String enumName = table.getDatabase() == null ? null
                        : table.getDatabase().getEnumColumnType(table.getName(), column);
                typeName = enumName == null ? "STRING" : enumName;
            }
            if (type == diesel.types.BitType.class || type == diesel.types.BitVaryingType.class) {
                Table.BitWidth width = Table.bitWidth(table.getName(), column);
                if (width != null) {
                    typeName += "(" + width.width() + ")";
                }
            }
            ddl.append("    ").append(column).append(" ").append(typeName);
            
            // Add PRIMARY KEY constraint
            if (column.equals(table.getPrimaryKeyColumn())) {
                ddl.append(" PRIMARY KEY");
            }
            
            // Add SEQUENCE constraint
            Map<String, Sequence> sequences = table.getSequences();
            if (sequences.containsKey(column)) {
                Sequence sequence = sequences.get(column);
                ddl.append(" SEQUENCE(").append(sequence.getName()).append(" ");
                ddl.append(sequence.getStartValue()).append(" ");
                ddl.append(sequence.getIncrement()).append(")");
            }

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

            ddl.append(",\n");
        }
        
        List<diesel.constraint.CheckConstraint> checks = table.getCheckConstraints();
        List<diesel.constraint.ForeignKeyConstraint> foreignKeys = table.getForeignKeys();
        if (!checks.isEmpty() || !foreignKeys.isEmpty()) {
            if (table.getColumns().size() > 0) {
                ddl.setLength(ddl.length() - 2);
            }
            ddl.append(",\n");
            int total = checks.size() + foreignKeys.size();
            int written = 0;
            for (diesel.constraint.CheckConstraint constraint : checks) {
                ddl.append("    ");
                if (constraint.getName() != null) {
                    ddl.append("CONSTRAINT ").append(constraint.getName()).append(' ');
                }
                ddl.append(constraint.describe());
                ddl.append(++written < total ? ",\n" : "\n");
            }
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
        } else if (table.getColumns().size() > 0) {
            ddl.setLength(ddl.length() - 2);
            ddl.append("\n");
        }
        ddl.append(")");

        return ddl.toString();
    }

    /**
     * Converts Java type names to SQL type names.
     *
     * @param type the Java type class
     * @return the SQL type name
     */
    private String getSqlTypeName(Class<?> type) {
        if (type == diesel.types.JsonbType.class) {
            return "JSONB";
        }
        if (type == diesel.types.ArrayType.class) {
            return SqlKeywords.TYPE_ARRAY;
        }
        if (type == diesel.types.IntervalType.class) {
            return SqlKeywords.TYPE_INTERVAL;
        }
        if (type == diesel.types.InetType.class) {
            return SqlKeywords.TYPE_INET;
        }
        if (type == diesel.types.CidrType.class) {
            return SqlKeywords.TYPE_CIDR;
        }
        if (type == diesel.types.BitType.class) {
            return SqlKeywords.TYPE_BIT;
        }
        if (type == diesel.types.BitVaryingType.class) {
            return SqlKeywords.TYPE_BIT_VARYING;
        }
        if (type == String.class) {
            return "STRING";
        } else if (type == Integer.class || type == int.class) {
            return "INTEGER";
        } else if (type == Long.class || type == long.class) {
            return "LONG";
        } else if (type == Short.class || type == short.class) {
            return "SHORT";
        } else if (type == Byte.class || type == byte.class) {
            return "BYTE";
        } else if (type == java.math.BigDecimal.class) {
            return "BIGDECIMAL";
        } else if (type == Float.class || type == float.class) {
            return "FLOAT";
        } else if (type == Double.class || type == double.class) {
            return "DOUBLE";
        } else if (type == Character.class || type == char.class) {
            return "CHAR";
        } else if (type == java.util.UUID.class) {
            return "UUID";
        } else if (type == Boolean.class || type == boolean.class) {
            return "BOOLEAN";
        } else if (type == java.time.LocalDate.class) {
            return "DATE";
        } else if (type == java.time.LocalDateTime.class) {
            return "DATETIME";
        } else if (type == java.time.Instant.class) {
            return "DATETIME_MS";
        } else {
            return "STRING"; // Default fallback
        }
    }

    @Override
    public String toString() {
        return "SHOW CREATE TABLE " + tableName;
    }
}