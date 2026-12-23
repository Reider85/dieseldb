package diesel.benchmarks.tpcc;

import diesel.Database;
import diesel.IsolationLevel;
import diesel.SerializationFailureException;

import java.util.List;
import java.util.Map;
import java.util.UUID;

/**
 * ACID anomaly checks for the TPC-C certification step (prompt4 #139).
 * Each check opens two explicit transactions on the same embedded database
 * and verifies that the reader keeps its snapshot at the requested level.
 */
public final class TpcCAcidChecker {

    /** Outcome of the three ANSI anomalies covered by the checker. */
    public record AcidReport(boolean dirtyReadPrevented, boolean nonRepeatableReadPrevented,
                             boolean phantomPrevented) {
        public boolean allPassed() {
            return dirtyReadPrevented && nonRepeatableReadPrevented && phantomPrevented;
        }
    }

    private static final String TABLE = "TPCC_ACID_VAL";

    private static final String SQL_INSERT_INTO = "INSERT INTO ";
    private static final String SQL_SELECT_COUNT_FROM = "SELECT COUNT(*) FROM ";

    private TpcCAcidChecker() {
    }

    /** Runs all three anomaly checks at the supplied isolation level. */
    public static AcidReport checkAll(Database db, IsolationLevel isolation) {
        setup(db);
        try {
            return new AcidReport(
                    dirtyReadPrevented(db, isolation),
                    nonRepeatableReadPrevented(db, isolation),
                    phantomPrevented(db, isolation));
        } finally {
            teardown(db);
        }
    }

    private static boolean dirtyReadPrevented(Database db, IsolationLevel isolation) {
        db.executeQuery(SQL_INSERT_INTO + TABLE + " (ID, VAL) VALUES (1, 'baseline')", null);
        UUID writer = begin(db, isolation);
        UUID reader = begin(db, isolation);
        try {
            db.executeQuery(SQL_INSERT_INTO + TABLE + " (ID, VAL) VALUES (2, 'dirty')", writer);
            Object count = scalar(db, SQL_SELECT_COUNT_FROM + TABLE + " WHERE VAL = 'dirty'", reader);
            return ((Number) count).longValue() == 0;
        } finally {
            rollback(db, writer);
            rollback(db, reader);
            clear(db);
        }
    }

    private static boolean nonRepeatableReadPrevented(Database db, IsolationLevel isolation) {
        db.executeQuery(SQL_INSERT_INTO + TABLE + " (ID, VAL) VALUES (1, 'original')", null);
        UUID reader = begin(db, isolation);
        try {
            Object before = scalar(db, "SELECT VAL FROM " + TABLE + " WHERE ID = 1", reader);
            UUID writer = begin(db, IsolationLevel.READ_COMMITTED);
            try {
                db.executeQuery("UPDATE " + TABLE + " SET VAL = 'changed' WHERE ID = 1", writer);
                commit(db, writer);
            } catch (SerializationFailureException e) {
                // SSI aborted the conflicting writer — the anomaly is prevented too.
            } finally {
                rollback(db, writer);
            }
            Object after = scalar(db, "SELECT VAL FROM " + TABLE + " WHERE ID = 1", reader);
            return String.valueOf(before).equals(String.valueOf(after));
        } finally {
            rollback(db, reader);
            clear(db);
        }
    }

    private static boolean phantomPrevented(Database db, IsolationLevel isolation) {
        db.executeQuery(SQL_INSERT_INTO + TABLE + " (ID, VAL) VALUES (1, 'a')", null);
        db.executeQuery(SQL_INSERT_INTO + TABLE + " (ID, VAL) VALUES (2, 'b')", null);
        UUID reader = begin(db, isolation);
        try {
            long before = ((Number) scalar(db, SQL_SELECT_COUNT_FROM + TABLE
                    + " WHERE ID > 0", reader)).longValue();
            UUID writer = begin(db, IsolationLevel.READ_COMMITTED);
            try {
                db.executeQuery(SQL_INSERT_INTO + TABLE + " (ID, VAL) VALUES (3, 'c')", writer);
                commit(db, writer);
            } catch (SerializationFailureException e) {
                // SSI aborted the conflicting writer — no phantom can appear.
            } finally {
                rollback(db, writer);
            }
            long after = ((Number) scalar(db, SQL_SELECT_COUNT_FROM + TABLE
                    + " WHERE ID > 0", reader)).longValue();
            return before == after;
        } finally {
            rollback(db, reader);
            clear(db);
        }
    }

    private static void setup(Database db) {
        db.executeQuery("CREATE TABLE " + TABLE
                + " (ID LONG PRIMARY KEY, VAL STRING)", null);
    }

    private static void clear(Database db) {
        db.executeQuery("DELETE FROM " + TABLE, null);
    }

    private static void teardown(Database db) {
        db.executeQuery("DROP TABLE " + TABLE, null);
    }

    private static UUID begin(Database db, IsolationLevel isolation) {
        return db.beginTransaction(isolation);
    }

    private static void commit(Database db, UUID tx) {
        db.executeQuery("COMMIT", tx);
    }

    private static void rollback(Database db, UUID tx) {
        try {
            db.executeQuery("ROLLBACK", tx);
        } catch (RuntimeException ignored) {
            // Already aborted by conflict detection.
        }
    }

    @SuppressWarnings("unchecked")
    private static Object scalar(Database db, String sql, UUID tx) {
        Object result = db.executeQuery(sql, tx);
        if (result instanceof List<?> rows) {
            if (rows.isEmpty()) {
                return null;
            }
            Object row = rows.get(0);
            if (row instanceof Map<?, ?> map && !map.isEmpty()) {
                return map.values().iterator().next();
            }
        }
        return result;
    }
}
