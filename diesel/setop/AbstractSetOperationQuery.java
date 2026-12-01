package diesel.setop;

import diesel.Table;

import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.function.Function;
import java.util.function.Supplier;

public abstract class AbstractSetOperationQuery implements SetOperationQuery {
    protected final SetOperationParser.ParsedSetOperation parsed;
    private long maxResultRows = 1_000_000L;
    private boolean maxResultRowsOverridden;

    protected AbstractSetOperationQuery(SetOperationParser.ParsedSetOperation parsed) {
        this.parsed = parsed;
    }

    @Override
    public List<String> getBranches() {
        return parsed.getBranches();
    }

    @Override
    public void setMaxResultRows(long rows) {
        this.maxResultRows = rows;
        this.maxResultRowsOverridden = true;
    }

    @Override
    public boolean isMaxResultRowsOverridden() {
        return maxResultRowsOverridden;
    }

    @Override
    public long getMaxResultRows() {
        return maxResultRows;
    }

    @Override
    public List<Map<String, Object>> execute(Function<String, Iterator<Map<String, Object>>> branchExecutor,
                                             long defaultMaxRows) {
        List<Supplier<Iterator<Map<String, Object>>>> suppliers = new ArrayList<>();
        for (String branch : parsed.getBranches()) {
            suppliers.add(() -> branchExecutor.apply(branch));
        }
        long rowLimit = maxResultRowsOverridden ? maxResultRows : defaultMaxRows;
        return new SetOperationExecutor(suppliers, parsed.getDistinct(), parsed.getOperators(),
                parsed.getColumnNames(), parsed.getOrderBy(), parsed.getLimit(), parsed.getOffset(), rowLimit).execute();
    }

    @Override
    public List<Map<String, Object>> execute(Table table) {
        throw new UnsupportedOperationException("Set operations require a database context");
    }
}
