package diesel.types;

/** Marker for the SQL CIDR column type; address arithmetic is shared with {@link InetType}. */
public final class CidrType {
    public static final String TYPE_NAME = "CIDR";

    private CidrType() {
        throw new AssertionError("No instances");
    }
}
