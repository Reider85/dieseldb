package diesel.setop;

import diesel.Query;
import diesel.Table;

import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.function.Function;
import java.util.function.Supplier;

public final class UnionQuery implements Query<List<Map<String, Object>>> {
    private final SetOperationParser.ParsedSetOperation parsed;
    private long maxResultRows = 1_000_000L;
    private boolean maxResultRowsOverridden;

    public UnionQuery(SetOperationParser.ParsedSetOperation parsed) {
        this.parsed = parsed;
    }

    public List<String> getBranches() {
        return parsed.getBranches();
    }

    public void setMaxResultRows(long rows) {
        this.maxResultRows = rows;
        this.maxResultRowsOverridden = true;
    }

    public boolean isMaxResultRowsOverridden() {
        return maxResultRowsOverridden;
    }

    public long getMaxResultRows() {
        return maxResultRows;
    }

    public List<Map<String, Object>> execute(Function<String, Iterator<Map<String, Object>>> branchExecutor,
                                             long defaultMaxRows) {
        List<Supplier<Iterator<Map<String, Object>>>> suppliers = new ArrayList<>();
        for (String branch : parsed.getBranches()) {
            suppliers.add(() -> branchExecutor.apply(branch));
        }
        long rowLimit = maxResultRowsOverridden ? maxResultRows : defaultMaxRows;
        return new SetOperationExecutor(suppliers, parsed.getDistinct(), parsed.getColumnNames(),
                parsed.getOrderBy(), parsed.getLimit(), parsed.getOffset(), rowLimit).execute();
    }

    @Override
    public List<Map<String, Object>> execute(Table table) {
        throw new UnsupportedOperationException("UNION requires a database context");
    }
}
