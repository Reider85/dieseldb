package diesel.window;

import java.math.BigDecimal;
import java.util.Objects;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

public final class WindowFrameSpec {
    public enum Mode { ROWS, RANGE }

    public enum BoundaryKind {
        UNBOUNDED_PRECEDING, PRECEDING, CURRENT_ROW, FOLLOWING, UNBOUNDED_FOLLOWING
    }

    public static final class Boundary {
        private final BoundaryKind kind;
        private final BigDecimal offset;

        private Boundary(BoundaryKind kind, BigDecimal offset) {
            this.kind = Objects.requireNonNull(kind, "kind must not be null");
            this.offset = offset == null ? BigDecimal.ZERO : offset;
        }

        public BoundaryKind kind() {
            return kind;
        }

        public BigDecimal offset() {
            return offset;
        }
    }

    private static final String BOUNDARY_PATTERN = "(?:UNBOUNDED\\s+(?:PRECEDING|FOLLOWING)"
            + "|\\d+(?:\\.\\d+)?\\s+(?:PRECEDING|FOLLOWING)|CURRENT\\s+ROW)";
    private static final Pattern FRAME_PATTERN = Pattern.compile(
            "(?i)^\\s*(ROWS|RANGE)\\s+(?:BETWEEN\\s+(" + BOUNDARY_PATTERN + ")\\s+AND\\s+("
                    + BOUNDARY_PATTERN + ")|(" + BOUNDARY_PATTERN + "))\\s*$");

    private final Mode mode;
    private final Boundary start;
    private final Boundary end;
    private final boolean explicit;

    private WindowFrameSpec(Mode mode, Boundary start, Boundary end, boolean explicit) {
        this.mode = Objects.requireNonNull(mode, "mode must not be null");
        this.start = Objects.requireNonNull(start, "start must not be null");
        this.end = Objects.requireNonNull(end, "end must not be null");
        this.explicit = explicit;
        if (start.kind() == BoundaryKind.UNBOUNDED_FOLLOWING) {
            throw new IllegalArgumentException("Frame start cannot be UNBOUNDED FOLLOWING");
        }
        if (end.kind() == BoundaryKind.UNBOUNDED_PRECEDING) {
            throw new IllegalArgumentException("Frame end cannot be UNBOUNDED PRECEDING");
        }
        if (rank(start.kind()) > rank(end.kind())) {
            throw new IllegalArgumentException("Frame start is after frame end");
        }
        if (mode == Mode.ROWS && (hasFraction(start) || hasFraction(end))) {
            throw new IllegalArgumentException("ROWS frame offsets must be integers");
        }
    }

    public static WindowFrameSpec defaultFrame() {
        return new WindowFrameSpec(Mode.RANGE,
                new Boundary(BoundaryKind.UNBOUNDED_PRECEDING, BigDecimal.ZERO),
                new Boundary(BoundaryKind.CURRENT_ROW, BigDecimal.ZERO), false);
    }

    public static WindowFrameSpec parse(String text) {
        if (text == null || text.isBlank()) {
            return defaultFrame();
        }
        Matcher matcher = FRAME_PATTERN.matcher(text);
        if (!matcher.matches()) {
            throw new IllegalArgumentException("Invalid window frame: " + text);
        }
        Mode mode = Mode.valueOf(matcher.group(1).toUpperCase());
        Boundary start;
        Boundary end;
        if (matcher.group(2) != null) {
            start = parseBoundary(matcher.group(2));
            end = parseBoundary(matcher.group(3));
        } else {
            Boundary single = parseBoundary(matcher.group(4));
            switch (single.kind()) {
                case UNBOUNDED_PRECEDING, PRECEDING -> {
                    start = single;
                    end = new Boundary(BoundaryKind.CURRENT_ROW, BigDecimal.ZERO);
                }
                case FOLLOWING, UNBOUNDED_FOLLOWING -> {
                    start = new Boundary(BoundaryKind.CURRENT_ROW, BigDecimal.ZERO);
                    end = single;
                }
                default -> {
                    start = single;
                    end = single;
                }
            }
        }
        return new WindowFrameSpec(mode, start, end, true);
    }

    public Mode mode() {
        return mode;
    }

    public Boundary start() {
        return start;
    }

    public Boundary end() {
        return end;
    }

    public boolean explicit() {
        return explicit;
    }

    private static Boundary parseBoundary(String text) {
        String normalized = text.trim().toUpperCase().replaceAll("\\s+", " ");
        return switch (normalized) {
            case "UNBOUNDED PRECEDING" -> new Boundary(BoundaryKind.UNBOUNDED_PRECEDING, BigDecimal.ZERO);
            case "UNBOUNDED FOLLOWING" -> new Boundary(BoundaryKind.UNBOUNDED_FOLLOWING, BigDecimal.ZERO);
            case "CURRENT ROW" -> new Boundary(BoundaryKind.CURRENT_ROW, BigDecimal.ZERO);
            default -> {
                String[] parts = normalized.split("\\s+");
                if (parts.length != 2) {
                    throw new IllegalArgumentException("Invalid window frame boundary: " + text);
                }
                BoundaryKind kind = parts[1].equals("PRECEDING")
                        ? BoundaryKind.PRECEDING : BoundaryKind.FOLLOWING;
                yield new Boundary(kind, new BigDecimal(parts[0]));
            }
        };
    }

    private static boolean hasFraction(Boundary boundary) {
        return boundary.offset().scale() > 0;
    }

    private static int rank(BoundaryKind kind) {
        return switch (kind) {
            case UNBOUNDED_PRECEDING -> -2;
            case PRECEDING -> -1;
            case CURRENT_ROW -> 0;
            case FOLLOWING -> 1;
            case UNBOUNDED_FOLLOWING -> 2;
        };
    }
}
