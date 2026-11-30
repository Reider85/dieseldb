package diesel.cte;

import java.util.ArrayDeque;
import java.util.Deque;
import java.util.Locale;
import java.util.Map;
import java.util.TreeMap;

import diesel.Table;

/**
 * Prompt4 #76: scope-chained registry of non-recursive common table
 * expressions. A nested {@code WITH} creates a child registry, so an inner CTE
 * shadows an outer CTE with the same name while resolution still falls back to
 * the outer scope.
 *
 * <p>The active registry is kept in a thread-local stack so that the engine's
 * table-resolution methods can see CTE results both while parsing and while
 * executing a statement (including nested subqueries evaluated through
 * {@code Database.executeQuery}).
 */
public final class CteRegistry {
    private static final ThreadLocal<Deque<CteRegistry>> ACTIVE = ThreadLocal.withInitial(ArrayDeque::new);

    private final Map<String, CommonTableExpression> definitions =
            new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
    private final CteRegistry parent;

    public CteRegistry() {
        this(null);
    }

    public CteRegistry(CteRegistry parent) {
        this.parent = parent;
    }

    /** Registers a CTE in the current scope; later definitions may reference earlier ones. */
    public void register(CommonTableExpression expression) {
        definitions.put(expression.getName().toUpperCase(Locale.ROOT), expression);
    }

    /** Resolves a name through this scope and its parents, or returns null. */
    public CommonTableExpression resolve(String name) {
        if (name == null) {
            return null;
        }
        String key = name.toUpperCase(Locale.ROOT);
        CteRegistry scope = this;
        while (scope != null) {
            CommonTableExpression expression = scope.definitions.get(key);
            if (expression != null) {
                return expression;
            }
            scope = scope.parent;
        }
        return null;
    }

    /** Creates a nested scope whose definitions shadow this registry's definitions. */
    public CteRegistry child() {
        return new CteRegistry(this);
    }

    /** Returns all CTE expressions defined in this scope. */
    public java.util.Collection<CommonTableExpression> definitions() {
        return definitions.values();
    }

    /** Returns a human-readable description of materialization decisions for all active CTEs. */
    public String describeDecisions() {
        StringBuilder sb = new StringBuilder();
        CteRegistry scope = this;
        while (scope != null) {
            for (CommonTableExpression expression : scope.definitions.values()) {
                sb.append("CTE ").append(expression.getName());
                Object decision = expression.getDecision();
                if (decision != null) {
                    sb.append(" [").append(decision).append(']');
                } else if (expression.getHint() != null) {
                    sb.append(" hint=").append(expression.getHint());
                }
                sb.append('\n');
            }
            scope = scope.parent;
        }
        return sb.toString();
    }

    /** Makes the registry visible to table resolution on the current thread. */
    public static void push(CteRegistry registry) {
        ACTIVE.get().push(registry);
    }

    /** Restores the registry that was active before the matching {@link #push}. */
    public static void pop() {
        Deque<CteRegistry> stack = ACTIVE.get();
        stack.pop();
        if (stack.isEmpty()) {
            ACTIVE.remove();
        }
    }

    /** Returns the innermost active registry, or null when no CTE is in scope. */
    public static CteRegistry current() {
        Deque<CteRegistry> stack = ACTIVE.get();
        return stack.peek();
    }

    /**
     * Returns the materialized table for a CTE name, or null when the name is
     * not defined in the active scope chain (or no CTE scope is active).
     */
    public static Table resolveTable(String name) {
        CteRegistry registry = current();
        if (registry == null) {
            return null;
        }
        CommonTableExpression expression = registry.resolve(name);
        return expression == null ? null : expression.getTable();
    }
}
