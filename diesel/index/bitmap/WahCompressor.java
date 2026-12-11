package diesel.index.bitmap;

import java.util.Arrays;
import java.util.BitSet;

/**
 * Word-Aligned Hybrid (WAH) compression for bitmaps (Prompt4 #135).
 *
 * <p>Each 64-bit word is either a <em>literal</em> (most significant bit set,
 * the remaining 63 bits hold bitmap data) or a <em>fill</em> word (most
 * significant bit clear, bit 62 holds the repeated value and the low 62 bits
 * hold the run length). Low-cardinality columns produce long runs of identical
 * bits, so a bitmap of a few megabytes typically shrinks to a few kilobytes.
 *
 * <p>The compressor is stateless and deterministic; no external bitset library
 * is required.
 */
public final class WahCompressor {
    /** Number of bits in one WAH word. */
    public static final int WORD_BITS = 64;
    /** Number of bitmap bits carried by a literal word. */
    public static final int LITERAL_BITS = 63;
    /** Marker for a literal word. */
    public static final long LITERAL_FLAG = 1L << 63;
    /** Marker for a fill word holding ones. */
    public static final long FILL_ONE_FLAG = 1L << 62;
    /** Mask covering the 62 run-length bits of a fill word. */
    public static final long FILL_RUN_MASK = (1L << 62) - 1;
    /** Runs shorter than this are cheaper to keep as literals. */
    public static final int MIN_FILL_RUN = 3;

    private WahCompressor() {
    }

    /**
     * Compresses the first {@code length} bits of {@code bits} into WAH words.
     *
     * @param bits   source bitmap, never null
     * @param length number of bitmap positions to consider
     * @return the compacted WAH word array (possibly empty)
     * @throws IllegalArgumentException if a run exceeds the 62-bit fill counter
     */
    public static long[] compress(BitSet bits, int length) {
        if (length < 0) {
            throw new IllegalArgumentException("Negative bitmap length: " + length);
        }
        long[] out = new long[Math.max(4, length / LITERAL_BITS + 2)];
        int size = 0;
        int position = 0;
        while (position < length) {
            boolean value = bits.get(position);
            int runEnd = position + 1;
            while (runEnd < length && bits.get(runEnd) == value) {
                runEnd++;
            }
            int run = runEnd - position;
            if (run >= MIN_FILL_RUN) {
                if (run > FILL_RUN_MASK) {
                    throw new IllegalArgumentException("WAH fill run too long: " + run);
                }
                out = ensureCapacity(out, size + 1);
                out[size++] = value ? FILL_ONE_FLAG | run : run;
                position = runEnd;
            } else {
                int chunk = Math.min(LITERAL_BITS, length - position);
                long literal = 0;
                for (int i = 0; i < chunk; i++) {
                    if (bits.get(position + i)) {
                        literal |= 1L << i;
                    }
                }
                out = ensureCapacity(out, size + 1);
                out[size++] = LITERAL_FLAG | literal;
                position += chunk;
            }
        }
        return Arrays.copyOf(out, size);
    }

    /**
     * Rebuilds the bitmap from WAH words.
     *
     * @param words  WAH words produced by {@link #compress(BitSet, int)}
     * @param length bitmap length to restore
     * @return the decompressed bitmap, never null
     */
    public static BitSet decompress(long[] words, int length) {
        BitSet bits = new BitSet(length);
        int position = 0;
        for (long word : words) {
            if (position >= length) {
                break;
            }
            if (isLiteral(word)) {
                long payload = word & Long.MAX_VALUE;
                int count = Math.min(LITERAL_BITS, length - position);
                for (int i = 0; i < count; i++) {
                    if ((payload & (1L << i)) != 0) {
                        bits.set(position + i);
                    }
                }
                position += LITERAL_BITS;
            } else {
                long run = fillRun(word);
                if (isFillOne(word)) {
                    int end = (int) Math.min((long) length, (long) position + run);
                    bits.set(position, end);
                }
                position += (int) Math.min(run, (long) Integer.MAX_VALUE - position);
            }
        }
        return bits;
    }

    /** Returns the number of set bits encoded in the WAH words. */
    public static long cardinality(long[] words) {
        long count = 0;
        for (long word : words) {
            if (isLiteral(word)) {
                count += Long.bitCount(word & Long.MAX_VALUE);
            } else if (isFillOne(word)) {
                count += fillRun(word);
            }
        }
        return count;
    }

    /** Returns true when the word carries 63 literal bitmap bits. */
    public static boolean isLiteral(long word) {
        return (word & LITERAL_FLAG) != 0;
    }

    /** Returns true when a fill word repeats ones (false repeats zeros). */
    public static boolean isFillOne(long word) {
        return !isLiteral(word) && (word & FILL_ONE_FLAG) != 0;
    }

    /** Returns the repeat count of a fill word. */
    public static long fillRun(long word) {
        return word & FILL_RUN_MASK;
    }

    private static long[] ensureCapacity(long[] words, int required) {
        if (required <= words.length) {
            return words;
        }
        return Arrays.copyOf(words, Math.max(required, words.length * 2));
    }
}
