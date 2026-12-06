package diesel.types;

/** Marker for the SQL BIT VARYING column type; values and operators are shared with {@link BitType}. */
public final class BitVaryingType {
    public static final String TYPE_NAME = "BIT VARYING";

    private BitVaryingType() {
        throw new AssertionError("No instances");
    }
}
