package diesel.setop;

import diesel.Table;

import java.util.ArrayList;
import java.util.Collections;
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
        long rowLimit = maxResultRowsOverridden ? maxResultRows : defaultMaxRows;
        SetOperationSchema schema = new SetOperationSchema(parsed.getColumnNames());
        List<Map<String, Object>> rows = evaluate(parsed.getExpression(), branchExecutor, schema);
        return new SetOperationExecutor(
                List.<Supplier<Iterator<Map<String, Object>>>>of(rows::iterator),
                List.of(false),
                Collections.singletonList(null),
                schema,
                parsed.getOrderBy(), parsed.getLimit(), parsed.getOffset(), rowLimit).execute();
    }

    private static List<Map<String, Object>> evaluate(SetOperationPrecedence.Expression expression,
                                                      Function<String, Iterator<Map<String, Object>>> branchExecutor,
                                                      SetOperationSchema schema) {
        if (expression instanceof SetOperationPrecedence.SelectOperand leaf) {
            List<Map<String, Object>> rows = new ArrayList<>();
            Iterator<Map<String, Object>> source = branchExecutor.apply(leaf.sql());
            while (source.hasNext()) {
                rows.add(source.next());
            }
            return rows;
        }
        SetOperationPrecedence.OperationChain chain = (SetOperationPrecedence.OperationChain) expression;
        List<Supplier<Iterator<Map<String, Object>>>> suppliers = new ArrayList<>();
        for (SetOperationPrecedence.Expression operand : chain.operands()) {
            if (operand instanceof SetOperationPrecedence.SelectOperand leaf) {
                suppliers.add(() -> branchExecutor.apply(leaf.sql()));
            } else {
                suppliers.add(() -> evaluate(operand, branchExecutor, schema).iterator());
            }
        }
        return new SetOperationExecutor(suppliers, chain.distinct(), chain.operators(), schema,
                List.of(), null, null, Long.MAX_VALUE).execute();
    }

    @Override
    public List<Map<String, Object>> execute(Table table) {
        throw new UnsupportedOperationException("Set operations require a database context");
    }
}
