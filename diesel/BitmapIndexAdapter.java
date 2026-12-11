package diesel;

import diesel.index.bitmap.BitmapIndex;

import java.io.Serializable;
import java.util.List;

/**
 * Bridges the {@code diesel.index.bitmap} library to the table's package-private
 * {@link Index} contract, following the GIN/FTS adapter pattern (Prompt4 #135).
 */
final class BitmapIndexAdapter implements Index, Serializable {
    private static final long serialVersionUID = 1L;

    private final BitmapIndex delegate;
    private final Class<?> keyType;

    BitmapIndexAdapter(String column, Class<?> keyType) {
        this.delegate = new BitmapIndex(column);
        this.keyType = keyType == null ? Object.class : keyType;
    }

    /** Returns the underlying bitmap index. */
    BitmapIndex bitmap() {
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
        return keyType;
    }

    @Override
    public String toString() {
        return delegate.toString();
    }
}
