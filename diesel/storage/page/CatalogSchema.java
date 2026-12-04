package diesel.storage.page;

import diesel.constraint.CheckConstraint;
import diesel.constraint.ForeignKeyConstraint;
import diesel.trigger.Trigger;
import diesel.storage.StorageType;
import diesel.storage.json.JsonEvent;
import diesel.storage.json.JsonStreamGenerator;
import diesel.storage.json.JsonStreamParser;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.EnumSet;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import java.util.StringJoiner;

/**
 * Schema of a single user table as stored by {@link CatalogTable} in the
 * catalog page (prompt4 #9, R3-002).
 *
 * <p>Serialisation is hand-written against the library-neutral
 * {@link JsonStreamGenerator}/{@link JsonStreamParser} streaming API (prompt 42),
 * so this class never imports a JSON library directly.
 */
public final class CatalogSchema {

    private String tableName;
    private final List<ColumnSchema> columns = new ArrayList<>();
    private String primaryKey;
    private StorageType storageType;
    private final List<String> sequences = new ArrayList<>();
    private final List<IndexSchema> indices = new ArrayList<>();
    private final List<ForeignKeySchema> foreignKeys = new ArrayList<>();
    private final List<CheckConstraintSchema> checkConstraints = new ArrayList<>();
    private final List<TriggerSchema> triggers = new ArrayList<>();
    private long schemaVersion = 1;
    private boolean materializedView;
    private String materializedViewDefinition;
    private String materializedViewRefreshPolicy;
    private String materializedViewRefreshInterval;
    private long materializedViewLastRefreshCsn;

    public CatalogSchema() {
    }

    public CatalogSchema(String tableName, List<ColumnSchema> columns, String primaryKey,
                         StorageType storageType, List<String> sequences, List<IndexSchema> indices) {
        this.tableName = tableName;
        if (columns != null) {
            this.columns.addAll(columns);
        }
        this.primaryKey = primaryKey;
        this.storageType = storageType;
        if (sequences != null) {
            this.sequences.addAll(sequences);
        }
        if (indices != null) {
            this.indices.addAll(indices);
        }
    }

    public List<ForeignKeySchema> getForeignKeys() {
        return foreignKeys;
    }

    public List<CheckConstraintSchema> getCheckConstraints() {
        return checkConstraints;
    }

    public List<TriggerSchema> getTriggers() {
        return triggers;
    }

    public void setTriggers(Collection<Trigger> definitions) {
        triggers.clear();
        if (definitions == null) {
            return;
        }
        for (Trigger definition : definitions) {
            triggers.add(TriggerSchema.from(definition));
        }
    }

    public void setCheckConstraints(List<CheckConstraint> constraints) {
        checkConstraints.clear();
        if (constraints == null) {
            return;
        }
        for (CheckConstraint constraint : constraints) {
            checkConstraints.add(new CheckConstraintSchema(
                    constraint.getName(), constraint.getExpression()));
        }
    }

    public void setForeignKeys(List<ForeignKeyConstraint> constraints) {
        foreignKeys.clear();
        if (constraints == null) {
            return;
        }
        for (ForeignKeyConstraint constraint : constraints) {
            foreignKeys.add(new ForeignKeySchema(
                    constraint.getName(), constraint.getChildColumn(), constraint.getParentTable(),
                    constraint.getParentColumn(), constraint.getOnDelete().name(),
                    constraint.getOnUpdate().name(), constraint.isValidated()));
        }
    }

    public String getTableName() {
        return tableName;
    }

    public void setTableName(String tableName) {
        // O2 Buffer-1 invariant: renaming a schema that is already registered in
        // CatalogTable would desynchronise its schemasByName name index. No caller
        // renames after insert (parse paths set the field before publication).
        this.tableName = tableName;
    }

    public List<ColumnSchema> getColumns() {
        return columns;
    }

    public String getPrimaryKey() {
        return primaryKey;
    }

    public void setPrimaryKey(String primaryKey) {
        this.primaryKey = primaryKey;
    }

    public StorageType getStorageType() {
        return storageType;
    }

    public void setStorageType(StorageType storageType) {
        this.storageType = storageType;
    }

    public List<String> getSequences() {
        return sequences;
    }

    public List<IndexSchema> getIndices() {
        return indices;
    }
    
    public long getSchemaVersion() {
        return schemaVersion;
    }
    
    public void setSchemaVersion(long schemaVersion) {
        this.schemaVersion = schemaVersion;
    }

    /** True when this table physically stores a materialized view (prompt4 #94). */
    public boolean isMaterializedView() {
        return materializedView;
    }

    public void setMaterializedView(boolean materializedView) {
        this.materializedView = materializedView;
    }

    /** The defining SELECT of a materialized view, {@code null} for plain tables. */
    public String getMaterializedViewDefinition() {
        return materializedViewDefinition;
    }

    public void setMaterializedViewDefinition(String materializedViewDefinition) {
        this.materializedViewDefinition = materializedViewDefinition;
    }

    /** Refresh policy name of a materialized view (prompt4 #95). */
    public String getMaterializedViewRefreshPolicy() {
        return materializedViewRefreshPolicy;
    }

    public void setMaterializedViewRefreshPolicy(String materializedViewRefreshPolicy) {
        this.materializedViewRefreshPolicy = materializedViewRefreshPolicy;
    }

    /** Quoted interval text of a {@code REFRESH EVERY} view. */
    public String getMaterializedViewRefreshInterval() {
        return materializedViewRefreshInterval;
    }

    public void setMaterializedViewRefreshInterval(String materializedViewRefreshInterval) {
        this.materializedViewRefreshInterval = materializedViewRefreshInterval;
    }

    /** CSN cursor of the last refresh, used by the delta journal. */
    public long getMaterializedViewLastRefreshCsn() {
        return materializedViewLastRefreshCsn;
    }

    public void setMaterializedViewLastRefreshCsn(long materializedViewLastRefreshCsn) {
        this.materializedViewLastRefreshCsn = materializedViewLastRefreshCsn;
    }

    /** Appends an index definition if one with the same name is not present yet. */
    public void addIndex(IndexSchema index) {
        if (index == null) {
            return;
        }
        indices.removeIf(existing -> existing.getName() != null && existing.getName().equals(index.getName()));
        indices.add(index);
    }

    /** Writes the whole catalog ({@code [ schema, ... ]}) as a JSON array. */
    static void writeArray(JsonStreamGenerator gen, List<CatalogSchema> schemas) throws IOException {
        gen.writeStartArray();
        for (CatalogSchema schema : schemas) {
            schema.write(gen);
        }
        gen.writeEndArray();
    }

    /** Reads a whole catalog JSON array produced by {@link #writeArray}. */
    static List<CatalogSchema> readArray(JsonStreamParser parser) throws IOException {
        List<CatalogSchema> schemas = new ArrayList<>();
        if (parser.nextToken() != JsonEvent.START_ARRAY) {
            throw new CatalogCorruptedException("catalog page must contain a JSON array of table schemas");
        }
        while (parser.nextToken() == JsonEvent.START_OBJECT) {
            schemas.add(readSchema(parser));
        }
        if (parser.currentEvent() != JsonEvent.END_ARRAY) {
            throw new CatalogCorruptedException("unterminated table schema array in catalog page");
        }
        return schemas;
    }

    private void write(JsonStreamGenerator gen) throws IOException {
        gen.writeStartObject();
        gen.writeFieldName("tableName");
        gen.writeString(tableName);
        gen.writeFieldName("schemaVersion");
        gen.writeNumber(schemaVersion);
        gen.writeFieldName("primaryKey");
        if (primaryKey == null) {
            gen.writeNull();
        } else {
            gen.writeString(primaryKey);
        }
        gen.writeFieldName("storageType");
        if (storageType == null) {
            gen.writeNull();
        } else {
            gen.writeString(storageType.getTypeName());
        }

        gen.writeFieldName("columns");
        gen.writeStartArray();
        for (ColumnSchema column : columns) {
            column.write(gen);
        }
        gen.writeEndArray();

        gen.writeFieldName("sequences");
        gen.writeStartArray();
        for (String sequence : sequences) {
            gen.writeString(sequence);
        }
        gen.writeEndArray();

        gen.writeFieldName("indices");
        gen.writeStartArray();
        for (IndexSchema index : indices) {
            index.write(gen);
        }
        gen.writeEndArray();
        gen.writeFieldName("foreignKeys");
        gen.writeStartArray();
        for (ForeignKeySchema foreignKey : foreignKeys) {
            foreignKey.write(gen);
        }
        gen.writeEndArray();
        gen.writeFieldName("checkConstraints");
        gen.writeStartArray();
        for (CheckConstraintSchema check : checkConstraints) {
            check.write(gen);
        }
        gen.writeEndArray();
        gen.writeFieldName("triggers");
        gen.writeStartArray();
        for (TriggerSchema trigger : triggers) {
            trigger.write(gen);
        }
        gen.writeEndArray();
        gen.writeFieldName("isMaterializedView");
        gen.writeBoolean(materializedView);
        gen.writeFieldName("materializedViewDefinition");
        if (materializedViewDefinition == null) {
            gen.writeNull();
        } else {
            gen.writeString(materializedViewDefinition);
        }
        gen.writeFieldName("materializedViewRefreshPolicy");
        if (materializedViewRefreshPolicy == null) {
            gen.writeNull();
        } else {
            gen.writeString(materializedViewRefreshPolicy);
        }
        gen.writeFieldName("materializedViewRefreshInterval");
        if (materializedViewRefreshInterval == null) {
            gen.writeNull();
        } else {
            gen.writeString(materializedViewRefreshInterval);
        }
        gen.writeFieldName("materializedViewLastRefreshCsn");
        gen.writeNumber(materializedViewLastRefreshCsn);
        gen.writeEndObject();
    }

    /** Reads one {@code {...}} schema object; the parser sits on its START_OBJECT. */
    private static CatalogSchema readSchema(JsonStreamParser parser) throws IOException {
        CatalogSchema schema = new CatalogSchema();
        while (parser.nextToken() == JsonEvent.FIELD_NAME) {
            String field = parser.currentName();
            JsonEvent value = parser.nextToken();
            switch (field) {
                case "tableName" -> schema.tableName = text(parser, value, field);
                case "schemaVersion" -> schema.schemaVersion = value == JsonEvent.VALUE_NULL
                        ? 0L : parser.getLongValue();
                case "primaryKey" -> schema.primaryKey = value == JsonEvent.VALUE_NULL
                        ? null : text(parser, value, field);
                case "storageType" -> schema.storageType = value == JsonEvent.VALUE_NULL
                        ? null : StorageType.fromString(text(parser, value, field));
                case "columns" -> readColumns(parser, value, schema.columns);
                case "sequences" -> readStrings(parser, value, schema.sequences);
                    case "indices" -> readIndices(parser, value, schema.indices);
                    case "foreignKeys" -> readForeignKeys(parser, value, schema.foreignKeys);
                    case "checkConstraints" -> readCheckConstraints(parser, value, schema.checkConstraints);
                    case "triggers" -> readTriggers(parser, value, schema.triggers);
                    case "isMaterializedView" -> schema.materializedView = bool(parser, value, field);
                    case "materializedViewDefinition" -> schema.materializedViewDefinition = value == JsonEvent.VALUE_NULL
                            ? null : text(parser, value, field);
                    case "materializedViewRefreshPolicy" -> schema.materializedViewRefreshPolicy = value == JsonEvent.VALUE_NULL
                            ? null : text(parser, value, field);
                    case "materializedViewRefreshInterval" -> schema.materializedViewRefreshInterval = value == JsonEvent.VALUE_NULL
                            ? null : text(parser, value, field);
                    case "materializedViewLastRefreshCsn" -> schema.materializedViewLastRefreshCsn = value == JsonEvent.VALUE_NULL
                            ? 0L : parser.getLongValue();
                    default -> parser.skipChildren();
            }
        }
        if (schema.tableName == null) {
            throw new CatalogCorruptedException("table schema without a tableName in catalog page");
        }
        return schema;
    }

    private static void readColumns(JsonStreamParser parser, JsonEvent event, List<ColumnSchema> out)
            throws IOException {
        if (event != JsonEvent.START_ARRAY) {
            throw new CatalogCorruptedException("columns must be a JSON array");
        }
        while (parser.nextToken() == JsonEvent.START_OBJECT) {
            out.add(ColumnSchema.read(parser));
        }
        if (parser.currentEvent() != JsonEvent.END_ARRAY) {
            throw new CatalogCorruptedException("unterminated columns array");
        }
    }

    private static void readIndices(JsonStreamParser parser, JsonEvent event, List<IndexSchema> out)
            throws IOException {
        if (event != JsonEvent.START_ARRAY) {
            throw new CatalogCorruptedException("indices must be a JSON array");
        }
        while (parser.nextToken() == JsonEvent.START_OBJECT) {
            out.add(IndexSchema.read(parser));
        }
        if (parser.currentEvent() != JsonEvent.END_ARRAY) {
            throw new CatalogCorruptedException("unterminated indices array");
        }
    }

    private static void readForeignKeys(JsonStreamParser parser, JsonEvent event, List<ForeignKeySchema> out)
            throws IOException {
        if (event != JsonEvent.START_ARRAY) {
            throw new CatalogCorruptedException("foreignKeys must be a JSON array");
        }
        while (parser.nextToken() == JsonEvent.START_OBJECT) {
            out.add(ForeignKeySchema.read(parser));
        }
        if (parser.currentEvent() != JsonEvent.END_ARRAY) {
            throw new CatalogCorruptedException("unterminated foreignKeys array");
        }
    }

    private static void readCheckConstraints(JsonStreamParser parser, JsonEvent event,
                                             List<CheckConstraintSchema> out) throws IOException {
        if (event != JsonEvent.START_ARRAY) {
            throw new CatalogCorruptedException("checkConstraints must be a JSON array");
        }
        while (parser.nextToken() == JsonEvent.START_OBJECT) {
            out.add(CheckConstraintSchema.read(parser));
        }
        if (parser.currentEvent() != JsonEvent.END_ARRAY) {
            throw new CatalogCorruptedException("unterminated checkConstraints array");
        }
    }

    private static void readTriggers(JsonStreamParser parser, JsonEvent event,
                                     List<TriggerSchema> out) throws IOException {
        if (event != JsonEvent.START_ARRAY) {
            throw new CatalogCorruptedException("triggers must be a JSON array");
        }
        while (parser.nextToken() == JsonEvent.START_OBJECT) {
            out.add(TriggerSchema.read(parser));
        }
        if (parser.currentEvent() != JsonEvent.END_ARRAY) {
            throw new CatalogCorruptedException("unterminated triggers array");
        }
    }

    private static void readStrings(JsonStreamParser parser, JsonEvent event, List<String> out)
            throws IOException {
        if (event != JsonEvent.START_ARRAY) {
            throw new CatalogCorruptedException("sequences must be a JSON array");
        }
        JsonEvent item;
        while ((item = parser.nextToken()) == JsonEvent.VALUE_STRING) {
            out.add(parser.getText());
        }
        if (item != JsonEvent.END_ARRAY) {
            throw new CatalogCorruptedException("unterminated sequences array");
        }
    }

    private static String text(JsonStreamParser parser, JsonEvent event, String field) throws IOException {
        if (event != JsonEvent.VALUE_STRING) {
            throw new CatalogCorruptedException("field '" + field + "' must be a JSON string");
        }
        return parser.getText();
    }

    /** Serialised column definition. */
    public static final class ColumnSchema {
        private String name;
        private String type;
        private boolean nullable;
        private boolean unique;
        private String defaultExpression;
        private String notNullConstraintName;
        private String defaultConstraintName;

        public ColumnSchema() {
        }

        public ColumnSchema(String name, String type, boolean nullable, boolean unique) {
            this(name, type, nullable, unique, null);
        }

        public ColumnSchema(String name, String type, boolean nullable, boolean unique,
                            String defaultExpression) {
            this(name, type, nullable, unique, defaultExpression, null, null);
        }

        public ColumnSchema(String name, String type, boolean nullable, boolean unique,
                            String defaultExpression, String notNullConstraintName,
                            String defaultConstraintName) {
            this.name = name;
            this.type = type;
            this.nullable = nullable;
            this.unique = unique;
            this.defaultExpression = defaultExpression;
            this.notNullConstraintName = notNullConstraintName;
            this.defaultConstraintName = defaultConstraintName;
        }

        public String getName() {
            return name;
        }

        public void setName(String name) {
            this.name = name;
        }

        public String getType() {
            return type;
        }

        public void setType(String type) {
            this.type = type;
        }

        public boolean isNullable() {
            return nullable;
        }

        public void setNullable(boolean nullable) {
            this.nullable = nullable;
        }

        public boolean isUnique() {
            return unique;
        }

        public void setUnique(boolean unique) {
            this.unique = unique;
        }

        public String getDefaultExpression() {
            return defaultExpression;
        }

        public void setDefaultExpression(String defaultExpression) {
            this.defaultExpression = defaultExpression;
        }

        public String getNotNullConstraintName() {
            return notNullConstraintName;
        }

        public void setNotNullConstraintName(String notNullConstraintName) {
            this.notNullConstraintName = notNullConstraintName;
        }

        public String getDefaultConstraintName() {
            return defaultConstraintName;
        }

        public void setDefaultConstraintName(String defaultConstraintName) {
            this.defaultConstraintName = defaultConstraintName;
        }

        private void write(JsonStreamGenerator gen) throws IOException {
            gen.writeStartObject();
            gen.writeFieldName("name");
            gen.writeString(name);
            gen.writeFieldName("type");
            gen.writeString(type);
            gen.writeFieldName("nullable");
            gen.writeBoolean(nullable);
            gen.writeFieldName("unique");
            gen.writeBoolean(unique);
            if (defaultExpression != null) {
                gen.writeFieldName("defaultExpression");
                gen.writeString(defaultExpression);
            }
            if (notNullConstraintName != null) {
                gen.writeFieldName("notNullConstraintName");
                gen.writeString(notNullConstraintName);
            }
            if (defaultConstraintName != null) {
                gen.writeFieldName("defaultConstraintName");
                gen.writeString(defaultConstraintName);
            }
            gen.writeEndObject();
        }

        private static ColumnSchema read(JsonStreamParser parser) throws IOException {
            ColumnSchema column = new ColumnSchema();
            while (parser.nextToken() == JsonEvent.FIELD_NAME) {
                String field = parser.currentName();
                JsonEvent value = parser.nextToken();
                switch (field) {
                    case "name" -> column.name = text(parser, value, field);
                    case "type" -> column.type = text(parser, value, field);
                    case "nullable" -> column.nullable = bool(parser, value, field);
                    case "unique" -> column.unique = bool(parser, value, field);
                    case "defaultExpression" -> {
                        if (value != JsonEvent.VALUE_NULL) {
                            column.defaultExpression = text(parser, value, field);
                        }
                    }
                    case "notNullConstraintName" -> {
                        if (value != JsonEvent.VALUE_NULL) {
                            column.notNullConstraintName = text(parser, value, field);
                        }
                    }
                    case "defaultConstraintName" -> {
                        if (value != JsonEvent.VALUE_NULL) {
                            column.defaultConstraintName = text(parser, value, field);
                        }
                    }
                    default -> parser.skipChildren();
                }
            }
            return column;
        }
    }

    /** Serialised index definition. */
    public static final class IndexSchema {
        private String name;
        private final List<String> columns = new ArrayList<>();
        private boolean unique;

        public IndexSchema() {
        }

        public IndexSchema(String name, List<String> columns, boolean unique) {
            this.name = name;
            if (columns != null) {
                this.columns.addAll(columns);
            }
            this.unique = unique;
        }

        public String getName() {
            return name;
        }

        public void setName(String name) {
            this.name = name;
        }

        public List<String> getColumns() {
            return columns;
        }

        public boolean isUnique() {
            return unique;
        }

        public void setUnique(boolean unique) {
            this.unique = unique;
        }

        private void write(JsonStreamGenerator gen) throws IOException {
            gen.writeStartObject();
            gen.writeFieldName("name");
            gen.writeString(name);
            gen.writeFieldName("unique");
            gen.writeBoolean(unique);
            gen.writeFieldName("columns");
            gen.writeStartArray();
            for (String column : columns) {
                gen.writeString(column);
            }
            gen.writeEndArray();
            gen.writeEndObject();
        }

        private static IndexSchema read(JsonStreamParser parser) throws IOException {
            IndexSchema index = new IndexSchema();
            while (parser.nextToken() == JsonEvent.FIELD_NAME) {
                String field = parser.currentName();
                JsonEvent value = parser.nextToken();
                switch (field) {
                    case "name" -> index.name = text(parser, value, field);
                    case "unique" -> index.unique = bool(parser, value, field);
                    case "columns" -> readStrings(parser, value, index.columns);
                    default -> parser.skipChildren();
                }
            }
            return index;
        }
    }

    private static boolean bool(JsonStreamParser parser, JsonEvent event, String field) throws IOException {
        if (event == JsonEvent.VALUE_TRUE) {
            return true;
        }
        if (event == JsonEvent.VALUE_FALSE) {
            return false;
        }
        throw new CatalogCorruptedException("field '" + field + "' must be a JSON boolean");
    }

    /** Fluent builder retained for readable test/DDL construction. */
    public static final class Builder {
        private String tableName;
        private final List<ColumnSchema> columns = new ArrayList<>();
        private String primaryKey;
        private StorageType storageType;
        private final List<String> sequences = new ArrayList<>();
        private final List<IndexSchema> indices = new ArrayList<>();
        private boolean materializedView;
        private String materializedViewDefinition;
        private String materializedViewRefreshPolicy;
        private String materializedViewRefreshInterval;
        private long materializedViewLastRefreshCsn;

        public Builder tableName(String tableName) {
            this.tableName = tableName;
            return this;
        }

        public Builder addColumn(String name, String type, boolean nullable, boolean unique) {
            this.columns.add(new ColumnSchema(name, type, nullable, unique));
            return this;
        }

        public Builder primaryKey(String primaryKey) {
            this.primaryKey = primaryKey;
            return this;
        }

        public Builder storageType(StorageType storageType) {
            this.storageType = storageType;
            return this;
        }

        public Builder addSequence(String sequence) {
            this.sequences.add(sequence);
            return this;
        }

        public Builder addIndex(String name, List<String> columns, boolean unique) {
            this.indices.add(new IndexSchema(name, columns, unique));
            return this;
        }

        public Builder materializedView(boolean materializedView) {
            this.materializedView = materializedView;
            return this;
        }

        public Builder materializedViewDefinition(String materializedViewDefinition) {
            this.materializedViewDefinition = materializedViewDefinition;
            return this;
        }

        public Builder materializedViewRefreshPolicy(String materializedViewRefreshPolicy) {
            this.materializedViewRefreshPolicy = materializedViewRefreshPolicy;
            return this;
        }

        public Builder materializedViewRefreshInterval(String materializedViewRefreshInterval) {
            this.materializedViewRefreshInterval = materializedViewRefreshInterval;
            return this;
        }

        public Builder materializedViewLastRefreshCsn(long materializedViewLastRefreshCsn) {
            this.materializedViewLastRefreshCsn = materializedViewLastRefreshCsn;
            return this;
        }

        public CatalogSchema build() {
            CatalogSchema schema = new CatalogSchema(tableName, columns, primaryKey, storageType, sequences, indices);
            schema.setMaterializedView(materializedView);
            schema.setMaterializedViewDefinition(materializedViewDefinition);
            schema.setMaterializedViewRefreshPolicy(materializedViewRefreshPolicy);
            schema.setMaterializedViewRefreshInterval(materializedViewRefreshInterval);
            schema.setMaterializedViewLastRefreshCsn(materializedViewLastRefreshCsn);
            return schema;
        }
    }

    public static final class TriggerSchema {
        private String name;
        private String events;
        private String bodySql;
        private String timing;
        private int priority;
        private String granularity;

        public TriggerSchema() {
        }

        public TriggerSchema(String name, String events, String bodySql) {
            this(name, events, bodySql, Trigger.Timing.BEFORE.name(), 0);
        }

        public TriggerSchema(String name, String events, String bodySql, String timing, int priority) {
            this(name, events, bodySql, timing, priority, Trigger.Granularity.ROW.name());
        }

        public TriggerSchema(String name, String events, String bodySql, String timing, int priority,
                             String granularity) {
            this.name = name;
            this.events = events;
            this.bodySql = bodySql;
            this.timing = timing;
            this.priority = priority;
            this.granularity = granularity;
        }

        static TriggerSchema from(Trigger trigger) {
            StringJoiner joiner = new StringJoiner(",");
            for (Trigger.Event event : trigger.getEvents()) {
                joiner.add(event.name());
            }
            return new TriggerSchema(trigger.getName(), joiner.toString(), trigger.getBodySql(),
                    trigger.getTiming().name(), trigger.getPriority(), trigger.getGranularity().name());
        }

        public Trigger toTrigger(String tableName) {
            Set<Trigger.Event> parsed = EnumSet.noneOf(Trigger.Event.class);
            if (events != null) {
                for (String event : events.split(",")) {
                    if (!event.isBlank()) {
                        parsed.add(Trigger.Event.valueOf(event.trim().toUpperCase(Locale.ROOT)));
                    }
                }
            }
            Trigger.Timing triggerTiming = timing == null || timing.isBlank()
                    ? Trigger.Timing.BEFORE
                    : Trigger.Timing.valueOf(timing.trim().toUpperCase(Locale.ROOT));
            Trigger.Granularity triggerGranularity = granularity == null || granularity.isBlank()
                    ? Trigger.Granularity.ROW
                    : Trigger.Granularity.valueOf(granularity.trim().toUpperCase(Locale.ROOT));
            return new Trigger(name, tableName, parsed, bodySql, triggerTiming, priority,
                    triggerGranularity);
        }

        public String getName() {
            return name;
        }

        public String getEvents() {
            return events;
        }

        public String getBodySql() {
            return bodySql;
        }

        public String getTiming() {
            return timing;
        }

        public int getPriority() {
            return priority;
        }

        public String getGranularity() {
            return granularity;
        }

        private void write(JsonStreamGenerator gen) throws IOException {
            gen.writeStartObject();
            gen.writeFieldName("name");
            if (name == null) {
                gen.writeNull();
            } else {
                gen.writeString(name);
            }
            gen.writeFieldName("events");
            if (events == null) {
                gen.writeNull();
            } else {
                gen.writeString(events);
            }
            gen.writeFieldName("bodySql");
            if (bodySql == null) {
                gen.writeNull();
            } else {
                gen.writeString(bodySql);
            }
            gen.writeFieldName("timing");
            if (timing == null) {
                gen.writeNull();
            } else {
                gen.writeString(timing);
            }
            gen.writeFieldName("priority");
            gen.writeNumber(priority);
            gen.writeFieldName("granularity");
            if (granularity == null) {
                gen.writeNull();
            } else {
                gen.writeString(granularity);
            }
            gen.writeEndObject();
        }

        private static TriggerSchema read(JsonStreamParser parser) throws IOException {
            TriggerSchema trigger = new TriggerSchema();
            while (parser.nextToken() == JsonEvent.FIELD_NAME) {
                String field = parser.currentName();
                JsonEvent value = parser.nextToken();
                switch (field) {
                    case "name" -> trigger.name = value == JsonEvent.VALUE_NULL
                            ? null : text(parser, value, field);
                    case "events" -> trigger.events = value == JsonEvent.VALUE_NULL
                            ? null : text(parser, value, field);
                    case "bodySql" -> trigger.bodySql = value == JsonEvent.VALUE_NULL
                            ? null : text(parser, value, field);
                    case "timing" -> trigger.timing = value == JsonEvent.VALUE_NULL
                            ? null : text(parser, value, field);
                    case "priority" -> trigger.priority = value == JsonEvent.VALUE_NULL
                            ? 0 : (int) parser.getLongValue();
                    case "granularity" -> trigger.granularity = value == JsonEvent.VALUE_NULL
                            ? null : text(parser, value, field);
                    default -> parser.skipChildren();
                }
            }
            return trigger;
        }
    }

    public static final class CheckConstraintSchema {
        private String name;
        private String expression;

        public CheckConstraintSchema() {
        }

        public CheckConstraintSchema(String name, String expression) {
            this.name = name;
            this.expression = expression;
        }

        public String getName() {
            return name;
        }

        public String getExpression() {
            return expression;
        }

        private void write(JsonStreamGenerator gen) throws IOException {
            gen.writeStartObject();
            gen.writeFieldName("name");
            if (name == null) {
                gen.writeNull();
            } else {
                gen.writeString(name);
            }
            gen.writeFieldName("expression");
            gen.writeString(expression);
            gen.writeEndObject();
        }

        private static CheckConstraintSchema read(JsonStreamParser parser) throws IOException {
            CheckConstraintSchema check = new CheckConstraintSchema();
            while (parser.nextToken() == JsonEvent.FIELD_NAME) {
                String field = parser.currentName();
                JsonEvent value = parser.nextToken();
                switch (field) {
                    case "name" -> check.name = value == JsonEvent.VALUE_NULL
                            ? null : text(parser, value, field);
                    case "expression" -> check.expression = text(parser, value, field);
                    default -> parser.skipChildren();
                }
            }
            return check;
        }
    }

    public static final class ForeignKeySchema {
        private String name;
        private String childColumn;
        private String parentTable;
        private String parentColumn;
        private String onDelete;
        private String onUpdate;
        private boolean validated = true;

        public ForeignKeySchema() {
        }

        public ForeignKeySchema(String name, String childColumn, String parentTable,
                                String parentColumn, String onDelete, String onUpdate) {
            this(name, childColumn, parentTable, parentColumn, onDelete, onUpdate, true);
        }

        public ForeignKeySchema(String name, String childColumn, String parentTable,
                                String parentColumn, String onDelete, String onUpdate,
                                boolean validated) {
            this.name = name;
            this.childColumn = childColumn;
            this.parentTable = parentTable;
            this.parentColumn = parentColumn;
            this.onDelete = onDelete;
            this.onUpdate = onUpdate;
            this.validated = validated;
        }

        public String getName() {
            return name;
        }

        public String getChildColumn() {
            return childColumn;
        }

        public String getParentTable() {
            return parentTable;
        }

        public String getParentColumn() {
            return parentColumn;
        }

        public String getOnDelete() {
            return onDelete;
        }

        public String getOnUpdate() {
            return onUpdate;
        }

        public boolean isValidated() {
            return validated;
        }

        private void write(JsonStreamGenerator gen) throws IOException {
            gen.writeStartObject();
            gen.writeFieldName("name");
            if (name == null) {
                gen.writeNull();
            } else {
                gen.writeString(name);
            }
            gen.writeFieldName("childColumn");
            gen.writeString(childColumn);
            gen.writeFieldName("parentTable");
            gen.writeString(parentTable);
            gen.writeFieldName("parentColumn");
            gen.writeString(parentColumn);
            gen.writeFieldName("onDelete");
            gen.writeString(onDelete);
            gen.writeFieldName("onUpdate");
            gen.writeString(onUpdate);
            gen.writeFieldName("validated");
            gen.writeBoolean(validated);
            gen.writeEndObject();
        }

        private static ForeignKeySchema read(JsonStreamParser parser) throws IOException {
            ForeignKeySchema fk = new ForeignKeySchema();
            while (parser.nextToken() == JsonEvent.FIELD_NAME) {
                String field = parser.currentName();
                JsonEvent value = parser.nextToken();
                switch (field) {
                    case "name" -> fk.name = value == JsonEvent.VALUE_NULL ? null : text(parser, value, field);
                    case "childColumn" -> fk.childColumn = text(parser, value, field);
                    case "parentTable" -> fk.parentTable = text(parser, value, field);
                    case "parentColumn" -> fk.parentColumn = text(parser, value, field);
                    case "onDelete" -> fk.onDelete = text(parser, value, field);
                    case "onUpdate" -> fk.onUpdate = text(parser, value, field);
                    case "validated" -> fk.validated = value != JsonEvent.VALUE_FALSE;
                    default -> parser.skipChildren();
                }
            }
            return fk;
        }
    }
}
