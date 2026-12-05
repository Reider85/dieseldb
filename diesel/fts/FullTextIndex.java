package diesel.fts;

import java.io.Serializable;
import java.util.List;

public final class FullTextIndex implements Serializable {

    private final String columnName;
    private final Language language;
    private final InvertedIndex inverted;

    public FullTextIndex(String columnName, Language language) {
        this.columnName = columnName;
        this.language = language;
        this.inverted = new InvertedIndex(language);
    }

    public FullTextIndex(String columnName) {
        this(columnName, Language.EN);
    }

    public String columnName() {
        return columnName;
    }

    public Language language() {
        return language;
    }

    public InvertedIndex inverted() {
        return inverted;
    }

    public int indexedRowCount() {
        return inverted.indexedRowCount();
    }

    public void insert(Object value, int rowIndex) {
        if (value instanceof CharSequence text) {
            inverted.add(text.toString(), rowIndex);
        }
    }

    public void remove(Object value, int rowIndex) {
        if (value instanceof CharSequence text) {
            inverted.remove(text.toString(), rowIndex);
        }
    }

    public List<Integer> search(TsQuery query) {
        return inverted.search(query);
    }

    public boolean matches(String text, TsQuery query) {
        return inverted.matches(text, query);
    }

    @Override
    public String toString() {
        return "FTS(" + columnName + ", " + language.code() + ")";
    }
}
