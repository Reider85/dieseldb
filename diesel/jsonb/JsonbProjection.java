package diesel.jsonb;

import java.io.Serializable;
import java.util.List;

public final class JsonbProjection implements Serializable {
    private static final long serialVersionUID = 1L;

    public enum Kind {
        EXTRACT, EXTRACT_TEXT, JSONB_SET, HAS_KEY, UUID_V4, UUID_V7, ARRAY_CONCAT,
        INET_SUBNET, INET_SUPERNET, INET_OVERLAP, BIT_AND, BIT_OR, BIT_XOR, BIT_NOT
    }

    private final Kind kind;
    private final String column;
    private final List<String> path;
    private final String valueLiteral;
    private final String resultKey;
    private final String alias;

    public JsonbProjection(Kind kind, String column, List<String> path, String valueLiteral,
                           String resultKey, String alias) {
        this.kind = kind;
        this.column = column;
        this.path = List.copyOf(path);
        this.valueLiteral = valueLiteral;
        this.resultKey = resultKey;
        this.alias = alias;
    }

    public Kind kind() {
        return kind;
    }

    public String column() {
        return column;
    }

    public List<String> path() {
        return path;
    }

    public String valueLiteral() {
        return valueLiteral;
    }

    public String resultKey() {
        return resultKey;
    }

    public String alias() {
        return alias;
    }
}
