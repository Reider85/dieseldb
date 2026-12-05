package diesel;

import diesel.jsonb.JsonbGinIndex;

import java.io.Serializable;
import java.util.List;

final class GinIndexAdapter implements Index, Serializable {
    private static final long serialVersionUID = 1L;

    private final JsonbGinIndex delegate;

    GinIndexAdapter(String column) {
        this.delegate = new JsonbGinIndex(column);
    }

    JsonbGinIndex gin() {
        return delegate;
    }

    @Override
    public void insert(Object key, int rowIndex) {
        delegate.insert(key, rowIndex);
    }

    @Override
    public void remove(Object key, int rowIndex) {
        delegate.remove(key, rowIndex);
    }

    @Override
    public List<Integer> search(Object key) {
        return delegate.search(key);
    }

    @Override
    public Class<?> getKeyType() {
        return String.class;
    }

    @Override
    public String toString() {
        return "GIN(" + delegate.column() + ")";
    }
}
