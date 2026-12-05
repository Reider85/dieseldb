package diesel;

import diesel.array.ArrayGinIndex;
import diesel.jsonb.JsonbGinIndex;
import diesel.types.ArrayType;

import java.io.Serializable;
import java.util.List;

final class GinIndexAdapter implements Index, Serializable {
    private static final long serialVersionUID = 1L;

    private final JsonbGinIndex jsonb;
    private final ArrayGinIndex array;
    private final String column;

    GinIndexAdapter(String column) {
        this(column, null);
    }

    GinIndexAdapter(String column, Class<?> columnType) {
        this.column = column;
        if (columnType == ArrayType.class) {
            this.jsonb = null;
            this.array = new ArrayGinIndex(column);
        } else {
            this.jsonb = new JsonbGinIndex(column);
            this.array = null;
        }
    }

    JsonbGinIndex gin() {
        return jsonb;
    }

    ArrayGinIndex arrayGin() {
        return array;
    }

    @Override
    public void insert(Object key, int rowIndex) {
        if (array != null) {
            array.insert(key, rowIndex);
        } else {
            jsonb.insert(key, rowIndex);
        }
    }

    @Override
    public void remove(Object key, int rowIndex) {
        if (array != null) {
            array.remove(key, rowIndex);
        } else {
            jsonb.remove(key, rowIndex);
        }
    }

    @Override
    public List<Integer> search(Object key) {
        return array != null ? array.search(key) : jsonb.search(key);
    }

    @Override
    public Class<?> getKeyType() {
        return String.class;
    }

    @Override
    public String toString() {
        return "GIN(" + column + ")";
    }
}
