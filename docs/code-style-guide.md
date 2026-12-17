# DieselDB Code Style Guide

This guide records the Java 21+ conventions adopted in prompt4 #159. It
applies to new code and to refactors of existing code.

## Records

Use a `record` for immutable data carriers, small value objects and AST
leaves where the state is exactly the constructor arguments and there is no
identity semantics.

```java
public record ColumnReference(String column) implements Expression {
    @Override
    public Object evaluate(Map<String, Object> existingRow, Map<String, Object> excludedRow) {
        return existingRow == null ? null : existingRow.get(column);
    }
}
```

Guidelines:

- Prefer a compact constructor for validation and normalization
  (`List.copyOf`, upper-casing identifiers, null checks).
- Do not convert mutable, stateful or heavily encapsulated classes (for
  example query execution objects with mutable counters) into records.
- Records already provide `equals`, `hashCode`, `toString` and accessors;
  do not add boilerplate duplicates.

## Sealed hierarchies

When an interface has a small, closed set of implementations, make it
`sealed` and list the permitted types. This enables exhaustive pattern
matching switches without a `default` branch.

```java
public sealed interface Expression
        permits LiteralExpression, ColumnReference, ExcludedReference,
                ArithmeticExpression, FunctionExpression {
}
```

## Pattern matching for switch

Replace long `if (x instanceof Type t) ... else if (...)` cascades with a
pattern matching `switch` (JEP 441). Keep the branches in the same order or
more-specific-first when subtypes overlap.

```java
return switch (expression) {
    case SelectOperand(String sql) -> execute(sql);
    case OperationChain(var operands, var operators, var distinct) ->
            executeChain(operands, operators, distinct);
};
```

## Record patterns

Use record patterns (JEP 440) to deconstruct records directly in a `switch`
or `instanceof` instead of matching the record and calling accessors manually.

```java
switch (boundary) {
    case Boundary(UNBOUNDED_PRECEDING, var offset) -> ...
    case Boundary(CURRENT_ROW, var ignored) -> ...
    default -> ...
}
```

## Testing and impact mapping

- Refactors must not change observable behavior; cover record accessors,
  equality and any classification helpers with focused unit tests.
- Keep tests in the matching JUnit tag group (`smoke`, `query`, `index`,
  `query-full`, `storage`, ...).
- When adding a new source file under `diesel/`, add a rule to
  `scripts/tia-mapping.txt` so Test-Impact Analysis covers it.
- Run the fast gate (`make compile`, `make test-incr`) for code-quality
  changes. Run timing/profile gates only when the change touches the query
  execution path or performance-sensitive code.
