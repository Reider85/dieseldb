package diesel.index.bitmap;

import java.io.Serializable;
import java.util.ArrayList;
import java.util.BitSet;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeSet;

/**
 * One compressed bitmap per distinct value of a low-cardinality column
 * (Prompt4 #135). NULL values live in a dedicated bitmap so {@code search(null)}
 * can return them without confusing them with any real value.
 *
 * <p>Raw {@link BitSet}s are kept for O(1) insert/remove; WAH-compressed
 * snapshots are produced lazily and cached until the next mutation.
 */
public final class BitmapIndex implements Serializable {
    private static final long serialVersionUID = 1L;

    private final String column;
    private final Map<Object, BitSet> values = new HashMap<>();
    private final BitSet nulls = new BitSet();
    private final Map<Object, CompressedBitmap> compressedValues = new HashMap<>();
    private CompressedBitmap compressedNulls;

    /**
     * Creates an empty bitmap index for a column.
     *
     * @param column column name, never null
     */
    public BitmapIndex(String column) {
        this.column = Objects.requireNonNull(column, "column");
    }

    /** Returns the indexed column name. */
    public String column() {
        return column;
    }

    /**
     * Associates a row with a value. A null key is routed to the NULL bitmap.
     *
     * @param key      indexed value, may be null
     * @param rowIndex physical row index
     */
    public void insert(Object key, int rowIndex) {
        bitmapFor(key).set(rowIndex);
        compressedValues.remove(key);
        compressedNulls = null;
    }

    /**
     * Removes a row from a value bitmap (or from the NULL bitmap).
     *
     * @param key      indexed value, may be null
     * @param rowIndex physical row index
     */
    public void remove(Object key, int rowIndex) {
        BitSet bits = bitmapFor(key);
        bits.clear(rowIndex);
        compressedValues.remove(key);
        compressedNulls = null;
    }

    /**
     * Returns the rows holding {@code key}; a null key searches the NULL bitmap.
     *
     * @param key indexed value, may be null
     * @return matching row indexes in ascending order, never null
     */
    public List<Integer> search(Object key) {
        BitSet bits = key == null ? nulls : values.get(key);
        if (bits == null || bits.isEmpty()) {
            return List.of();
        }
        List<Integer> rows = new ArrayList<>(bits.cardinality());
        for (int row = bits.nextSetBit(0); row >= 0; row = bits.nextSetBit(row + 1)) {
            rows.add(row);
        }
        return rows;
    }

    /** Returns true when the row is indexed under the given key. */
    public boolean contains(Object key, int rowIndex) {
        BitSet bits = key == null ? nulls : values.get(key);
        return bits != null && bits.get(rowIndex);
    }

    /** Returns the number of indexed rows for a value (or NULL). */
    public int cardinality(Object key) {
        BitSet bits = key == null ? nulls : values.get(key);
        return bits == null ? 0 : bits.cardinality();
    }

    /** Returns the distinct non-null values that have at least one row. */
    public Set<Object> keys() {
        TreeSet<Object> sorted = new TreeSet<>((a, b) -> String.valueOf(a).compareTo(String.valueOf(b)));
        for (Map.Entry<Object, BitSet> entry : values.entrySet()) {
            if (!entry.getValue().isEmpty()) {
                sorted.add(entry.getKey());
            }
        }
        return sorted;
    }

    /** Returns a copy of the raw bits for a value, or an empty BitSet. */
    public BitSet raw(Object key) {
        BitSet source = key == null ? nulls : values.get(key);
        BitSet copy = new BitSet();
        if (source != null) {
            copy.or(source);
        }
        return copy;
    }

    /** Returns the WAH-compressed bitmap for a value (empty when unknown). */
    public CompressedBitmap compressed(Object key) {
        if (key == null) {
            return compressedNullBitmap();
        }
        return compressedValues.computeIfAbsent(key, k -> {
            BitSet bits = values.get(k);
            return bits == null ? CompressedBitmap.empty(0)
                    : CompressedBitmap.fromBitSet(bits, bits.length());
        });
    }

    /** Returns the WAH-compressed NULL bitmap. */
    public CompressedBitmap compressedNullBitmap() {
        if (compressedNulls == null) {
            compressedNulls = CompressedBitmap.fromBitSet(nulls, nulls.length());
        }
        return compressedNulls;
    }

    /** Returns the number of distinct non-null values with rows. */
    public int distinctValueCount() {
        return keys().size();
    }

    /** Returns the total number of indexed row associations, including NULLs. */
    public int size() {
        int total = nulls.cardinality();
        for (BitSet bits : values.values()) {
            total += bits.cardinality();
        }
        return total;
    }

    @Override
    public String toString() {
        return "BitmapIndex[" + column + ", distinct=" + distinctValueCount()
                + ", nulls=" + nulls.cardinality() + "]";
    }

    private BitSet bitmapFor(Object key) {
        if (key == null) {
            return nulls;
        }
        return values.computeIfAbsent(key, ignored -> new BitSet());
    }
}
