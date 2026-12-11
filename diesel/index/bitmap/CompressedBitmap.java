package diesel.index.bitmap;

import java.io.Serializable;
import java.util.Arrays;
import java.util.BitSet;
import java.util.Objects;
import java.util.stream.IntStream;

/**
 * A WAH-compressed bitmap over a fixed number of positions (Prompt4 #135).
 *
 * <p>The word array is immutable; bitwise operations return new instances so
 * they can be combined safely during a scan. {@link #serializedSizeBytes()}
 * exposes the compressed footprint used by the compression acceptance checks.
 */
public final class CompressedBitmap implements Serializable {
    private static final long serialVersionUID = 1L;

    private final long[] words;
    private final int length;
    private final long cardinality;

    /**
     * Creates a compressed bitmap from existing WAH words.
     *
     * @param words  WAH words, copied defensively
     * @param length number of bitmap positions
     */
    public CompressedBitmap(long[] words, int length) {
        if (length < 0) {
            throw new IllegalArgumentException("Negative bitmap length: " + length);
        }
        this.words = Arrays.copyOf(Objects.requireNonNull(words, "words"), words.length);
        this.length = length;
        this.cardinality = WahCompressor.cardinality(this.words);
    }

    /** Compresses all set bits in the first {@code length} positions. */
    public static CompressedBitmap fromBitSet(BitSet bits, int length) {
        return new CompressedBitmap(WahCompressor.compress(Objects.requireNonNull(bits, "bits"), length), length);
    }

    /** Returns an empty bitmap of the given length. */
    public static CompressedBitmap empty(int length) {
        return new CompressedBitmap(new long[0], length);
    }

    /** Returns the decompressed bitmap (fresh copy). */
    public BitSet toBitSet() {
        return WahCompressor.decompress(words, length);
    }

    /** Returns true when {@code index} is set. */
    public boolean get(int index) {
        if (index < 0 || index >= length) {
            return false;
        }
        long position = 0;
        for (long word : words) {
            if (WahCompressor.isLiteral(word)) {
                if (index < position + WahCompressor.LITERAL_BITS) {
                    return (word & (1L << (index - position))) != 0;
                }
                position += WahCompressor.LITERAL_BITS;
            } else {
                long run = WahCompressor.fillRun(word);
                if (index < position + run) {
                    return WahCompressor.isFillOne(word);
                }
                position += run;
            }
        }
        return false;
    }

    /** Returns the number of set positions. */
    public int cardinality() {
        return (int) cardinality;
    }

    /** Returns the number of bitmap positions. */
    public int length() {
        return length;
    }

    /** Returns the number of WAH words used by this bitmap. */
    public int wordCount() {
        return words.length;
    }

    /** Returns a copy of the WAH words. */
    public long[] words() {
        return words.clone();
    }

    /** Returns the compressed footprint in bytes. */
    public int serializedSizeBytes() {
        return words.length * WahCompressor.WORD_BITS / Byte.SIZE;
    }

    /** Intersection with another bitmap of the same length. */
    public CompressedBitmap and(CompressedBitmap other) {
        checkSameLength(other);
        BitSet result = toBitSet();
        result.and(other.toBitSet());
        return fromBitSet(result, length);
    }

    /** Union with another bitmap of the same length. */
    public CompressedBitmap or(CompressedBitmap other) {
        checkSameLength(other);
        BitSet result = toBitSet();
        result.or(other.toBitSet());
        return fromBitSet(result, length);
    }

    /** Positions set here but not in {@code other} (NOT of the other bitmap). */
    public CompressedBitmap andNot(CompressedBitmap other) {
        checkSameLength(other);
        BitSet result = toBitSet();
        result.andNot(other.toBitSet());
        return fromBitSet(result, length);
    }

    /** Symmetric difference with another bitmap of the same length. */
    public CompressedBitmap xor(CompressedBitmap other) {
        checkSameLength(other);
        BitSet result = toBitSet();
        result.xor(other.toBitSet());
        return fromBitSet(result, length);
    }

    /** Returns true when the two bitmaps share at least one set position. */
    public boolean intersects(CompressedBitmap other) {
        checkSameLength(other);
        BitSet probe = toBitSet();
        probe.and(other.toBitSet());
        return !probe.isEmpty();
    }

    /** Returns the set positions in ascending order. */
    public int[] toIntArray() {
        return toBitSet().stream().toArray();
    }

    /** Streams the set positions in ascending order. */
    public IntStream stream() {
        return toBitSet().stream();
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (!(o instanceof CompressedBitmap other)) {
            return false;
        }
        return length == other.length && Arrays.equals(words, other.words);
    }

    @Override
    public int hashCode() {
        return 31 * length + Arrays.hashCode(words);
    }

    @Override
    public String toString() {
        return "CompressedBitmap[length=" + length + ", cardinality=" + cardinality
                + ", words=" + words.length + "]";
    }

    private CompressedBitmap checkSameLength(CompressedBitmap other) {
        if (other.length != length) {
            throw new IllegalArgumentException("Bitmap length mismatch: " + length + " vs " + other.length);
        }
        return other;
    }
}
