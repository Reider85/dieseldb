package diesel.index.bitmap;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.util.BitSet;
import java.util.Random;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** WAH compression acceptance checks (Prompt4 #135: 1MB raw -> <100KB). */
@Tag("index")
class WahCompressionTest {
    @Test
    void roundTripsRandomAndSparseBitmaps() {
        Random random = new Random(1345L);
        for (int length : new int[]{1, 64, 65, 1000, 10_000}) {
            BitSet source = new BitSet(length);
            for (int i = 0; i < length; i++) {
                if (random.nextInt(5) == 0) {
                    source.set(i);
                }
            }
            CompressedBitmap compressed = CompressedBitmap.fromBitSet(source, length);
            assertEquals(source, compressed.toBitSet(), "length=" + length);
            assertEquals(source.cardinality(), compressed.cardinality());
            assertEquals(source.cardinality(), WahCompressor.cardinality(compressed.words()));
        }
    }

    @Test
    void encodesLiteralAndFillWords() {
        BitSet ones = new BitSet();
        ones.set(0, 1000);
        long[] fillWords = WahCompressor.compress(ones, 1000);
        assertEquals(1, fillWords.length);
        assertTrue(WahCompressor.isFillOne(fillWords[0]));
        assertEquals(1000L, WahCompressor.fillRun(fillWords[0]));
        assertEquals(8, new CompressedBitmap(fillWords, 1000).serializedSizeBytes());

        BitSet alternating = new BitSet();
        for (int i = 0; i < 256; i += 2) {
            alternating.set(i);
        }
        long[] literalWords = WahCompressor.compress(alternating, 256);
        assertTrue(literalWords.length > 0);
        assertTrue(WahCompressor.isLiteral(literalWords[0]));
        assertEquals(alternating, WahCompressor.decompress(literalWords, 256));
    }

    @Test
    void oneMegabyteRawBitmapCompressesBelowOneHundredKilobytes() {
        int length = 1024 * 1024 * Byte.SIZE;
        BitSet source = new BitSet(length);
        for (int i = 0; i < length; i += 4096) {
            source.set(i, Math.min(i + 2048, length));
        }

        CompressedBitmap compressed = CompressedBitmap.fromBitSet(source, length);
        assertTrue(compressed.serializedSizeBytes() < 100 * 1024,
                "WAH footprint " + compressed.serializedSizeBytes() + " bytes");
        assertEquals(source.cardinality(), compressed.cardinality());
        assertEquals(source, compressed.toBitSet());
    }

    @Test
    void longRunsGiveFourToEightTimesCompression() {
        assertEquals(4, compressionRatio(256));
        assertEquals(8, compressionRatio(512));
    }

    @Test
    void bitwiseOperationsReturnNewBitmaps() {
        BitSet left = new BitSet(200);
        BitSet right = new BitSet(200);
        left.set(0, 100);
        right.set(50, 150);
        CompressedBitmap a = CompressedBitmap.fromBitSet(left, 200);
        CompressedBitmap b = CompressedBitmap.fromBitSet(right, 200);

        assertEquals(50, a.and(b).cardinality());
        assertEquals(150, a.or(b).cardinality());
        assertEquals(50, a.andNot(b).cardinality());
        assertEquals(100, a.xor(b).cardinality());
        assertTrue(a.intersects(b));
        assertFalse(CompressedBitmap.empty(200).intersects(a));
        assertTrue(a.get(0));
        assertFalse(a.get(150));
        assertEquals(200, a.length());
        assertEquals(100, a.cardinality());
    }

    private int compressionRatio(int runLength) {
        int length = 64 * 1024;
        BitSet source = new BitSet(length);
        for (int i = 0; i < length; i += runLength * 2) {
            source.set(i, Math.min(i + runLength, length));
        }
        CompressedBitmap compressed = CompressedBitmap.fromBitSet(source, length);
        assertEquals(source, compressed.toBitSet());
        return (length / Byte.SIZE) / compressed.serializedSizeBytes();
    }
}
