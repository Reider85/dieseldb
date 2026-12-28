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
        return new SetOperationExecutor(new SetOperationExecutor.Spec(
                List.<Supplier<Iterator<Map<String, Object>>>>of(rows::iterator),
                List.of(false),
                Collections.singletonList(null),
                schema,
                parsed.getOrderBy(), parsed.getLimit(), parsed.getOffset(), rowLimit)).execute();
    }

    private static List<Map<String, Object>> evaluate(SetOperationPrecedence.Expression expression,
                                                      Function<String, Iterator<Map<String, Object>>> branchExecutor,
                                                      SetOperationSchema schema) {
        return switch (expression) {
            case SetOperationPrecedence.SelectOperand(String sql) -> {
                List<Map<String, Object>> rows = new ArrayList<>();
                Iterator<Map<String, Object>> source = branchExecutor.apply(sql);
                while (source.hasNext()) {
                    rows.add(source.next());
                }
                yield rows;
            }
            case SetOperationPrecedence.OperationChain(var operands, var operators, var distinct) -> {
                List<Supplier<Iterator<Map<String, Object>>>> suppliers = new ArrayList<>();
                for (SetOperationPrecedence.Expression operand : operands) {
                    Supplier<Iterator<Map<String, Object>>> supplier = switch (operand) {
                        case SetOperationPrecedence.SelectOperand(String sql) ->
                                () -> branchExecutor.apply(sql);
                        case SetOperationPrecedence.OperationChain chain ->
                                () -> evaluate(chain, branchExecutor, schema).iterator();
                    };
                    suppliers.add(supplier);
                }
                yield new SetOperationExecutor(new SetOperationExecutor.Spec(suppliers, distinct,
                        operators, schema, List.of(), null, null, Long.MAX_VALUE)).execute();
            }
        };
    }

    @Override
    public List<Map<String, Object>> execute(Table table) {
        throw new UnsupportedOperationException("Set operations require a database context");
    }
}
