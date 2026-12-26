package diesel;

import java.util.Collections;
import java.util.List;
import java.util.Map;

/**
 * Prompt 4 #157: {@code BULK STATUS} reports the last bulk load's progress,
 * row counts and skipped bad rows. Modeled on {@link AlterStatusQuery}; the
 * row is assembled by {@code Database.executeBulkStatus()} at dispatch time.
 */
public final class BulkStatusQuery implements Query<List<Map<String, Object>>> {

    @Override
    public List<Map<String, Object>> execute(Table table) {
        return Collections.emptyList();
    }

    @Override
    public boolean equals(Object o) {
        return this == o || (o != null && getClass() == o.getClass());
    }

    @Override
    public int hashCode() {
        return BulkStatusQuery.class.hashCode();
    }

    @Override
    public String toString() {
        return "BulkStatusQuery{}";
    }
}
