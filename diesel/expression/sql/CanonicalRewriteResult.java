package diesel.expression.sql;

import java.util.ArrayList;
import java.util.List;

public record CanonicalRewriteResult(String sql, List<SqlMarker> markers) {

    public CanonicalRewriteResult {
        markers = List.copyOf(markers == null ? new ArrayList<SqlMarker>() : markers);
    }
}
