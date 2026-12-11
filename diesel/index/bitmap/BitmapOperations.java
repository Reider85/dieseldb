package diesel.index.bitmap;

import java.util.BitSet;
import java.util.Objects;

/**
 * Bitwise AND/OR/NOT helpers for combining bitmap-index scans over a common
 * row space (Prompt4 #136, step 2/3).
 *
 * <p>{@link CompressedBitmap} encodes each bitmap with a length derived from
 * its own highest set bit. Combining bitmaps from different columns therefore
 * requires normalising every operand to the table's physical row count;
 * {@link #valueBitmap(BitmapIndex, Object, int)} performs that normalisation
 * from the raw bits kept by {@link BitmapIndex}.
 */
public final class BitmapOperations {
    private BitmapOperations() {
        throw new AssertionError("No instances");
    }

    /**
     * Returns a bitmap with every position in {@code [0, length)} set.
     *
     * @param length number of bitmap positions, non-negative
     * @return the all-ones bitmap
     */
    public static CompressedBitmap universe(int length) {
        checkLength(length);
        BitSet all = new BitSet(length);
        all.set(0, length);
        return CompressedBitmap.fromBitSet(all, length);
    }

    /**
     * Returns the bitmap for {@code key}, normalised to {@code length} positions.
     * A {@code null} key selects the dedicated NULL bitmap.
     *
     * @param index  bitmap index to read, never null
     * @param key    indexed value, may be null
     * @param length table physical row count, non-negative
     * @return a compressed bitmap of exactly {@code length} positions
     */
    public static CompressedBitmap valueBitmap(BitmapIndex index, Object key, int length) {
        Objects.requireNonNull(index, "index");
        checkLength(length);
        return CompressedBitmap.fromBitSet(index.raw(key), length);
    }

    /** Returns the intersection of two equally sized bitmaps. */
    public static CompressedBitmap and(CompressedBitmap left, CompressedBitmap right) {
        return left.and(right);
    }

    /** Returns the union of two equally sized bitmaps. */
    public static CompressedBitmap or(CompressedBitmap left, CompressedBitmap right) {
        return left.or(right);
    }

    /** Returns the positions set in {@code left} but not in {@code right}. */
    public static CompressedBitmap andNot(CompressedBitmap left, CompressedBitmap right) {
        return left.andNot(right);
    }

    /**
     * Returns the complement of {@code bitmap} over {@code length} positions.
     *
     * @param bitmap  bitmap to negate, never null
     * @param length  universe size matching the bitmap length
     * @return the NOT bitmap
     */
    public static CompressedBitmap not(CompressedBitmap bitmap, int length) {
        Objects.requireNonNull(bitmap, "bitmap");
        checkLength(length);
        return universe(length).andNot(bitmap);
    }

    /** Returns the set positions (row ids) of {@code bitmap} in ascending order. */
    public static int[] rowIds(CompressedBitmap bitmap) {
        Objects.requireNonNull(bitmap, "bitmap");
        return bitmap.toIntArray();
    }

    /**
     * Returns the raw bits for {@code key} without WAH compression. The bitmap
     * index keeps raw {@link BitSet}s for O(1) mutation, so scan-time
     * combinations can work directly on them and skip a compress/decompress
     * round trip per predicate.
     *
     * @param index bitmap index to read, never null
     * @param key   indexed value, may be null for the NULL bitmap
     * @return a fresh copy of the raw bits
     */
    public static BitSet valueBits(BitmapIndex index, Object key) {
        Objects.requireNonNull(index, "index");
        return index.raw(key);
    }

    /** Returns a fresh bitset with every position in {@code [0, length)} set. */
    public static BitSet universeBits(int length) {
        checkLength(length);
        BitSet all = new BitSet(length);
        all.set(0, length);
        return all;
    }

    /** Returns the intersection of two bitsets as a fresh bitset. */
    public static BitSet andBits(BitSet left, BitSet right) {
        BitSet result = (BitSet) Objects.requireNonNull(left, "left").clone();
        result.and(Objects.requireNonNull(right, "right"));
        return result;
    }

    /** Returns the union of two bitsets as a fresh bitset. */
    public static BitSet orBits(BitSet left, BitSet right) {
        BitSet result = (BitSet) Objects.requireNonNull(left, "left").clone();
        result.or(Objects.requireNonNull(right, "right"));
        return result;
    }

    /** Returns the complement of {@code bits} over {@code [0, length)}. */
    public static BitSet notBits(BitSet bits, int length) {
        BitSet result = universeBits(length);
        result.andNot(Objects.requireNonNull(bits, "bits"));
        return result;
    }

    /** Returns the set positions of {@code bits} in ascending order. */
    public static int[] rowIds(BitSet bits) {
        return Objects.requireNonNull(bits, "bits").stream().toArray();
    }

    private static void checkLength(int length) {
        if (length < 0) {
            throw new IllegalArgumentException("Negative bitmap length: " + length);
        }
    }
}
