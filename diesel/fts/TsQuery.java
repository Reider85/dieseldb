package diesel.fts;

import java.io.Serializable;
import java.util.ArrayList;
import java.util.List;

public final class TsQuery implements Serializable {

    public enum Kind {
        EMPTY,
        TERM,
        PHRASE,
        AND,
        OR,
        NOT
    }

    private final Kind kind;
    private final List<String> terms;
    private final List<TsQuery> children;

    private TsQuery(Kind kind, List<String> terms, List<TsQuery> children) {
        this.kind = kind;
        this.terms = List.copyOf(terms);
        this.children = List.copyOf(children);
    }

    public static TsQuery empty() {
        return new TsQuery(Kind.EMPTY, List.of(), List.of());
    }

    public static TsQuery term(String term) {
        return new TsQuery(Kind.TERM, List.of(term), List.of());
    }

    public static TsQuery phrase(List<String> terms) {
        return new TsQuery(Kind.PHRASE, terms, List.of());
    }

    public static TsQuery and(List<TsQuery> children) {
        return new TsQuery(Kind.AND, List.of(), children);
    }

    public static TsQuery or(List<TsQuery> children) {
        return new TsQuery(Kind.OR, List.of(), children);
    }

    public static TsQuery not(TsQuery child) {
        return new TsQuery(Kind.NOT, List.of(), List.of(child));
    }

    public Kind kind() {
        return kind;
    }

    public List<String> terms() {
        return terms;
    }

    public List<TsQuery> children() {
        return children;
    }

    public boolean isEmpty() {
        return kind == Kind.EMPTY;
    }

    @Override
    public String toString() {
        return switch (kind) {
            case EMPTY -> "<empty>";
            case TERM -> quote(terms.get(0));
            case PHRASE -> "\"" + String.join(" ", terms) + "\"";
            case NOT -> "!" + child(0);
            case AND -> "(" + String.join(" & ", renderedChildren()) + ")";
            case OR -> "(" + String.join(" | ", renderedChildren()) + ")";
        };
    }

    private List<String> renderedChildren() {
        List<String> result = new ArrayList<>(children.size());
        for (TsQuery child : children) {
            result.add(child.toString());
        }
        return result;
    }

    private String child(int index) {
        return children.get(index).toString();
    }

    private static String quote(String value) {
        return "'" + value.replace("'", "''") + "'";
    }
}
