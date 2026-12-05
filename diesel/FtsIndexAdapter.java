package diesel;

import diesel.fts.FullTextIndex;
import diesel.fts.Language;
import diesel.fts.TsQuery;

import java.io.Serializable;
import java.util.List;

final class FtsIndexAdapter implements Index, Serializable {

    private final FullTextIndex delegate;

    FtsIndexAdapter(String columnName, Language language) {
        this.delegate = new FullTextIndex(columnName, language);
    }

    FullTextIndex fullText() {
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
        return key instanceof TsQuery query ? delegate.search(query) : List.of();
    }

    @Override
    public Class<?> getKeyType() {
        return String.class;
    }

    @Override
    public String toString() {
        return delegate.toString();
    }
}
