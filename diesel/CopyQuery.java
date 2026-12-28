package diesel;

import diesel.bulk.CopyOptions;

import java.nio.file.Path;

/**
 * Prompt 4 #156: a {@code COPY table FROM ...} / {@code COPY table TO ...}
 * statement. Execution is owned by {@code Database} (it needs the table
 * registry and the transaction context); {@code STDIN}/{@code STDOUT} targets
 * are recognized by the parser but only the libpq layer can execute them.
 */
class CopyQuery implements Query<String> {
    enum Direction { FROM, TO }

    enum Target { FILE, STDIN, STDOUT }

    private final String tableName;
    private final Direction direction;
    private final Target target;
    private final String filePath;
    private final CopyOptions options;

    CopyQuery(String tableName, Direction direction, Target target, String filePath, CopyOptions options) {
        this.tableName = tableName;
        this.direction = direction;
        this.target = target;
        this.filePath = filePath;
        this.options = options;
    }

    CopyQuery(String tableName, Direction direction, String filePath, CopyOptions options) {
        this(tableName, direction, resolveTarget(direction, filePath), filePath, options);
    }

    private static Target resolveTarget(Direction direction, String filePath) {
        if (filePath != null) {
            return Target.FILE;
        }
        return direction == Direction.FROM ? Target.STDIN : Target.STDOUT;
    }

    String getTableName() {
        return tableName;
    }

    Direction getDirection() {
        return direction;
    }

    Target getTarget() {
        return target;
    }

    String getFilePath() {
        return filePath;
    }

    Path getPath() {
        if (filePath == null) {
            throw new IllegalStateException("COPY target is not a file: " + target);
        }
        return Path.of(filePath);
    }

    CopyOptions getOptions() {
        return options;
    }

    boolean isFrom() {
        return direction == Direction.FROM;
    }

    @Override
    public String execute(Table table) {
        throw new UnsupportedOperationException("COPY requires a database");
    }
}
