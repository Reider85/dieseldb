package diesel.jsonb;

import java.io.Serializable;
import java.util.List;

public record JsonbProjection(Kind kind, String column, List<String> path, String valueLiteral, String resultKey, String alias) implements Serializable {
    private static final long serialVersionUID = 1L;

    public enum Kind {
        EXTRACT, EXTRACT_TEXT, JSONB_SET, HAS_KEY, UUID_V4, UUID_V7, ARRAY_CONCAT,
        INET_SUBNET, INET_SUPERNET, INET_OVERLAP, BIT_AND, BIT_OR, BIT_XOR, BIT_NOT
    }public JsonbProjection {
        path = List.copyOf(path);
    }

}
