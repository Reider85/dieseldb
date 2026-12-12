package diesel.expression.sql;

import java.util.ArrayList;
import java.util.List;

public final class SqlMarkerContext {

    private static final ThreadLocal<List<SqlMarker>> CURRENT = ThreadLocal.withInitial(ArrayList::new);

    private SqlMarkerContext() {
    }

    public static void begin() {
        CURRENT.set(new ArrayList<>());
    }

    public static void add(SqlMarker marker) {
        CURRENT.get().add(marker);
    }

    public static List<SqlMarker> current() {
        return List.copyOf(CURRENT.get());
    }

    public static void end() {
        CURRENT.remove();
    }
}
