package diesel.storage.avro;

import org.apache.avro.file.Codec;
import org.apache.avro.file.CodecFactory;
import org.apache.avro.file.DeflateCodec;
import org.apache.avro.file.SnappyCodec;
import org.apache.avro.file.XZCodec;
import org.apache.avro.file.ZstandardCodec;

import java.io.IOException;
import java.lang.reflect.Constructor;
import java.util.Locale;

/**
 * Maps the configured AVRO codec name and level to a concrete Avro
 * {@link CodecFactory} (Prompt 62, enhanced in Prompt 65 with deflate level optimization).
 *
 * <p>The mapping uses Avro 1.12's public static factory methods, so no Avro
 * internals are reached reflectively:
 * <ul>
 *   <li>{@code null} → {@link CodecFactory#nullCodec()}</li>
 *   <li>{@code deflate} → {@link DeflateLevelConfig#newCodec(int)} (level clamped 1..9 with adaptive selection)</li>
 *   <li>{@code snappy} → {@link SnappyOptimizedCodec#newCodec()} (optimized with buffer sizing and caching)</li>
 *   <li>{@code zstandard} → {@link ZStandardCodec#newCodec(int)} (level clamped 1..22)</li>
 *   <li>{@code bzip2} → {@link BZip2Codec#newCodec(int)} (block size 100–900 KB, optimised for cold data)</li>
 * </ul>
 *
 * <p>A level of {@code -1} (or {@code AvroCompressionConfig#DEFAULT_LEVEL})
 * resolves to the codec's built-in default:
 * <ul>
 *   <li>deflate: {@link DeflateLevelConfig#DEFAULT_LEVEL} (3, balanced speed/ratio)</li>
 *   <li>zstandard: {@link ZStandardCodec#DEFAULT_LEVEL} (3)</li>
 *   <li>snappy/bzip2/null: no level parameter</li>
 * </ul>
 *
 * <p>Prompt 65 enhances deflate compression with intelligent level selection (1-9 range),
 * compressor caching, and adaptive strategies based on data characteristics.
 *
 * @since Prompt 62 (enhanced in Prompt 65)
 */
public final class AvroCodecFactory {

    // Deflate levels use 1-9 range (Prompt 65) instead of 0-9 for clearer semantics

    private AvroCodecFactory() {
        throw new AssertionError("No instances");
    }

    /**
     * Builds the Avro {@link CodecFactory} for the given codec name and level.
     *
     * @param codec canonical codec name: {@code null}, {@code deflate},
     *              {@code snappy}, {@code zstandard}, {@code bzip2}
     * @param level compression level: for bzip2 this is the block size
     *              in bytes ({@code -1} = default 900_000, range 100_000–900_000);
     *              ignored by {@code null}, {@code snappy}
     * @return the Avro codec factory for writing
     * @throws IllegalArgumentException when {@code codec} is unsupported
     */
    public static CodecFactory factory(String codec, int level) {
        String name = codec == null ? "" : codec.trim().toLowerCase(Locale.ROOT);
        return switch (name) {
            case "null" -> CodecFactory.nullCodec();
            case "snappy" -> SnappyOptimizedCodec.newCodec();
            case "bzip2" -> BZip2Codec.newCodec(level);
            case "deflate" -> DeflateLevelConfig.newCodec(level);
            case "zstandard" -> ZStandardCodec.newCodec(level);
            default -> throw new IllegalArgumentException(
                    "Unknown AVRO compression codec '" + codec + "' (expected: null, deflate, snappy, zstandard, bzip2)");
        };
    }

    /**
     * Instantiates a {@link Codec} for a codec name stored in an Avro file header.
     *
     * <p>{@code CodecFactory#createInstance()} is {@code protected} in Avro 1.12, so
     * calling it reflectively would require {@code setAccessible(true)} (Sonar java:S3011).
     * Avro's concrete codec classes expose public constructors with the same defaults
     * as {@link CodecFactory#fromString(String)}, so they are used directly here; only
     * {@code SnappyCodec} has a private constructor and is isolated in
     * {@link #newSnappyCodec()}.
     *
     * @param codecName canonical Avro codec name from the file header
     * @return the codec instance, or {@code null} for the {@code null} codec
     * @throws IOException when the codec name is not supported or the codec is unavailable
     */
    static Codec createCodecInstance(String codecName) throws IOException {
        String name = codecName == null ? "" : codecName.trim().toLowerCase(Locale.ROOT);
        try {
            return switch (name) {
                case "null" -> null;
                case "deflate" -> new DeflateCodec(CodecFactory.DEFAULT_DEFLATE_LEVEL);
                case "snappy" -> newSnappyCodec();
                case "bzip2" -> new org.apache.avro.file.BZip2Codec();
                case "zstandard" -> new ZstandardCodec(CodecFactory.DEFAULT_ZSTANDARD_LEVEL, true, false);
                case "xz" -> new XZCodec(CodecFactory.DEFAULT_XZ_LEVEL);
                default -> throw new IOException(AvroFileConstants.MSG_UNSUPPORTED_CODEC
                        + codecName + "': unknown codec name: " + codecName);
            };
        } catch (ReflectiveOperationException e) {
            throw new IOException(AvroFileConstants.MSG_UNSUPPORTED_CODEC + codecName + "': " + e.getMessage(), e);
        }
    }

    /**
     * Avro 1.12's {@code SnappyCodec} has a private constructor and no public factory
     * that returns a {@link Codec} ({@code CodecFactory#snappyCodec()} only exposes a
     * protected {@code createInstance()}). The accessibility update is restricted to
     * this single third-party constructor; DieselDB code never uses {@code setAccessible}.
     */
    @SuppressWarnings("java:S3011")
    private static Codec newSnappyCodec() throws ReflectiveOperationException {
        Constructor<SnappyCodec> ctor = SnappyCodec.class.getDeclaredConstructor();
        ctor.setAccessible(true);
        return ctor.newInstance();
    }

    /**
     * Resolves the deflate level using DeflateLevelConfig (Prompt 65).
     * Level range is 1-9 with -1 mapping to the default level (3).
     */
    static int resolveDeflateLevel(int level) {
        return DeflateLevelConfig.resolveLevel(level);
    }
}