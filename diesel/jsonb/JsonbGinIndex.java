package diesel.jsonb;

import diesel.types.JsonbValue;

import java.io.Serializable;
import java.util.ArrayList;
import java.util.BitSet;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

public final class JsonbGinIndex implements Serializable {
    private static final long serialVersionUID = 1L;

    public record KeyProbe(String key) implements Serializable {
        private static final long serialVersionUID = 1L;
    }

    public record TermProbe(String term) implements Serializable {
        private static final long serialVersionUID = 1L;
    }

    private final String column;
    private final Map<String, BitSet> postings = new HashMap<>();
    private final BitSet rows = new BitSet();

    public JsonbGinIndex(String column) {
        this.column = column;
    }

    public String column() {
        return column;
    }

    public int indexedRowCount() {
        return rows.cardinality();
    }

    public int termCount() {
        return postings.size();
    }

    public void insert(Object key, int rowIndex) {
        JsonbValue value = asValue(key);
        if (value == null) {
            return;
        }
        for (String term : value.terms()) {
            postings.computeIfAbsent("T:" + term, ignored -> new BitSet()).set(rowIndex);
        }
        for (String path : value.keyPaths()) {
            int dot = path.lastIndexOf('.');
            postings.computeIfAbsent("K:" + (dot >= 0 ? path.substring(dot + 1) : path),
                    ignored -> new BitSet()).set(rowIndex);
        }
        rows.set(rowIndex);
    }

    public void remove(Object key, int rowIndex) {
        JsonbValue value = asValue(key);
        if (value == null) {
            return;
        }
        for (String term : value.terms()) {
            clear("T:" + term, rowIndex);
        }
        for (String path : value.keyPaths()) {
            int dot = path.lastIndexOf('.');
            clear("K:" + (dot >= 0 ? path.substring(dot + 1) : path), rowIndex);
        }
        rows.clear(rowIndex);
    }

    private void clear(String term, int rowIndex) {
        BitSet bucket = postings.get(term);
        if (bucket != null) {
            bucket.clear(rowIndex);
            if (bucket.isEmpty()) {
                postings.remove(term);
            }
        }
    }

    public List<Integer> search(Object probe) {
        if (probe == null) {
            return List.of();
        }
        Set<String> required = requiredTerms(probe);
        if (required.isEmpty()) {
            return List.of();
        }
        BitSet result = intersectPostings(required);
        if (result == null || result.isEmpty()) {
            return List.of();
        }
        List<Integer> sorted = new ArrayList<>();
        for (int row = result.nextSetBit(0); row >= 0; row = result.nextSetBit(row + 1)) {
            sorted.add(row);
        }
        return sorted;
    }

    private Set<String> requiredTerms(Object probe) {
        Set<String> required = new LinkedHashSet<>();
        switch (probe) {
            case KeyProbe keyProbe -> required.add("K:" + keyProbe.key());
            case TermProbe termProbe -> required.add("T:" + termProbe.term());
            case null, default -> {
                JsonbValue value = asValue(probe);
                if (value != null) {
                    for (String term : value.terms()) {
                        required.add("T:" + term);
                    }
                }
            }
        }
        return required;
    }

    private BitSet intersectPostings(Set<String> required) {
        BitSet result = null;
        for (String term : required) {
            BitSet bucket = postings.get(term);
            if (bucket == null || bucket.isEmpty()) {
                return null;
            }
            if (result == null) {
                result = (BitSet) bucket.clone();
                continue;
            }
            result.and(bucket);
            if (result.isEmpty()) {
                return null;
            }
        }
        return result;
    }

    private static JsonbValue asValue(Object key) {
        if (key instanceof JsonbValue value) {
            return value;
        }
        if (key instanceof CharSequence text) {
            try {
                return JsonbValue.parse(text.toString());
            } catch (IllegalArgumentException e) {
                return null;
            }
        }
        return null;
    }
}
