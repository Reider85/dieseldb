package diesel.setop;

import diesel.Query;

import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.function.Function;

public interface SetOperationQuery extends Query<List<Map<String, Object>>> {

    List<String> getBranches();

    void setMaxResultRows(long rows);

    boolean isMaxResultRowsOverridden();

    long getMaxResultRows();

    List<Map<String, Object>> execute(Function<String, Iterator<Map<String, Object>>> branchExecutor,
                                      long defaultMaxRows);

    static SetOperationQuery create(SetOperationParser.ParsedSetOperation parsed) {
        for (SetOperator operator : parsed.getOperators()) {
            if (operator == SetOperator.INTERSECT) {
                return new IntersectQuery(parsed);
            }
            if (operator == SetOperator.EXCEPT) {
                return new ExceptQuery(parsed);
            }
        }
        return new UnionQuery(parsed);
    }
}
