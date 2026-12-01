package diesel.setop;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

public final class SetOperationPrecedence {
    private SetOperationPrecedence() {
    }

    public sealed interface Expression permits SelectOperand, OperationChain {
    }

    public record SelectOperand(String sql) implements Expression {
    }

    public record OperationChain(List<Expression> operands, List<SetOperator> operators,
                                 List<Boolean> distinct) implements Expression {
        public OperationChain {
            operands = List.copyOf(operands);
            operators = Collections.unmodifiableList(new ArrayList<>(operators));
            distinct = List.copyOf(distinct);
        }
    }

    public static Expression build(List<Expression> operands, List<SetOperator> operators, List<Boolean> distinct) {
        if (operands.isEmpty()) {
            throw new IllegalArgumentException("Empty set operation expression");
        }
        List<Expression> groups = new ArrayList<>();
        List<SetOperator> groupOperators = new ArrayList<>();
        List<Boolean> groupDistinct = new ArrayList<>();
        int index = 0;
        while (index < operands.size()) {
            List<Expression> chainOperands = new ArrayList<>();
            List<SetOperator> chainOperators = new ArrayList<>();
            List<Boolean> chainDistinct = new ArrayList<>();
            chainOperands.add(operands.get(index));
            chainOperators.add(null);
            chainDistinct.add(distinct.get(index));
            int next = index + 1;
            while (next < operands.size() && operators.get(next) == SetOperator.INTERSECT) {
                chainOperands.add(operands.get(next));
                chainOperators.add(SetOperator.INTERSECT);
                chainDistinct.add(distinct.get(next));
                next++;
            }
            groups.add(chainOperands.size() == 1 ? chainOperands.get(0)
                    : new OperationChain(chainOperands, chainOperators, chainDistinct));
            groupOperators.add(operators.get(index));
            groupDistinct.add(distinct.get(index));
            index = next;
        }
        if (groups.size() == 1) {
            return groups.get(0);
        }
        return new OperationChain(groups, groupOperators, groupDistinct);
    }
}
