package diesel.array;

import diesel.types.ArrayType;

import java.io.Serializable;
import java.util.ArrayList;
import java.util.BitSet;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/** Inverted index over ARRAY elements: one BitSet posting list per element key. */
public final class ArrayGinIndex implements Serializable {
    private static final long serialVersionUID = 1L;

    public record AnyProbe(List<Object> elements) implements Serializable {
        private static final long serialVersionUID = 1L;
        public AnyProbe {
            elements = List.copyOf(elements);
        }
    }

    public record AllProbe(List<Object> elements) implements Serializable {
        private static final long serialVersionUID = 1L;
        public AllProbe {
            elements = List.copyOf(elements);
        }
    }

    private final String column;
    private final Map<String, BitSet> postings = new HashMap<>();
    private final BitSet rows = new BitSet();

    public ArrayGinIndex(String column) {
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
        List<Object> values = ArrayType.asList(key);
        if (values == null) {
            return;
        }
        for (String term : terms(values)) {
            postings.computeIfAbsent(term, ignored -> new BitSet()).set(rowIndex);
        }
        rows.set(rowIndex);
    }

    public void remove(Object key, int rowIndex) {
        List<Object> values = ArrayType.asList(key);
        if (values == null) {
            return;
        }
        for (String term : terms(values)) {
            clear(term, rowIndex);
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
        if (probe instanceof AllProbe all) {
            return requireAll(all.elements());
        }
        if (probe instanceof AnyProbe any) {
            return anyOf(any.elements());
        }
        List<Object> values = ArrayType.asList(probe);
        return values == null ? List.of() : requireAll(values);
    }

    private List<Integer> requireAll(List<Object> elements) {
        Set<String> required = terms(elements);
        if (required.isEmpty()) {
            return List.of();
        }
        BitSet result = null;
        for (String term : required) {
            BitSet bucket = postings.get(term);
            if (bucket == null || bucket.isEmpty()) {
                return List.of();
            }
            if (result == null) {
                result = (BitSet) bucket.clone();
            } else {
                result.and(bucket);
            }
            if (result.isEmpty()) {
                return List.of();
            }
        }
        return result == null ? List.of() : sorted(result);
    }

    private List<Integer> anyOf(List<Object> elements) {
        BitSet result = new BitSet();
        for (String term : terms(elements)) {
            BitSet bucket = postings.get(term);
            if (bucket != null) {
                result.or(bucket);
            }
        }
        return sorted(result);
    }

    private static List<Integer> sorted(BitSet bits) {
        List<Integer> result = new ArrayList<>();
        for (int row = bits.nextSetBit(0); row >= 0; row = bits.nextSetBit(row + 1)) {
            result.add(row);
        }
        return result;
    }

    private static Set<String> terms(List<Object> values) {
        Set<String> result = new LinkedHashSet<>();
        for (Object value : values) {
            result.add(value instanceof List<?> nested
                    ? "E:" + ArrayType.canonical(nested) : "E:" + String.valueOf(value));
        }
        return result;
    }
}
