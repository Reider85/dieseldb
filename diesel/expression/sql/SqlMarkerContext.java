package diesel.expression.sql;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.List;

public final class SqlMarkerContext {

    private static final ThreadLocal<Deque<List<SqlMarker>>> SCOPES = new ThreadLocal<>();

    private SqlMarkerContext() {
    }

    /** Opens a nested marker scope; {@link #end()} restores the enclosing one. */
    public static void begin() {
        Deque<List<SqlMarker>> scopes = SCOPES.get();
        if (scopes == null) {
            scopes = new ArrayDeque<>();
            SCOPES.set(scopes);
        }
        scopes.push(new ArrayList<>());
    }

    /** Adds a marker to the active scope; calls outside a scope are intentionally ignored. */
    public static void add(SqlMarker marker) {
        Deque<List<SqlMarker>> scopes = SCOPES.get();
        if (marker == null || scopes == null || scopes.isEmpty()) {
            return;
        }
        scopes.peek().add(marker);
    }

    public static List<SqlMarker> current() {
        Deque<List<SqlMarker>> scopes = SCOPES.get();
        if (scopes == null || scopes.isEmpty()) {
            return List.of();
        }
        return List.copyOf(scopes.peek());
    }

    public static void end() {
        Deque<List<SqlMarker>> scopes = SCOPES.get();
        if (scopes == null || scopes.isEmpty()) {
            return;
        }
        scopes.pop();
        if (scopes.isEmpty()) {
            SCOPES.remove();
        }
    }
}
