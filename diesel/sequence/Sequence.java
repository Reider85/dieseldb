package diesel.sequence;

import java.util.List;
import java.util.Map;

public final class Sequence {
    public static final String TABLE = "DIESEL_SEQUENCES";
    public static final List<String> COLUMNS = List.of(
            "NAME", "START_VALUE", "INCREMENT", "MIN_VALUE", "MAX_VALUE",
            "CYCLE", "CACHE_SIZE", "CURRENT_VALUE");

    public static final String COL_NAME = "NAME";
    public static final String COL_START = "START_VALUE";
    public static final String COL_INCREMENT = "INCREMENT";
    public static final String COL_MIN = "MIN_VALUE";
    public static final String COL_MAX = "MAX_VALUE";
    public static final String COL_CYCLE = "CYCLE";
    public static final String COL_CACHE = "CACHE_SIZE";
    public static final String COL_CURRENT = "CURRENT_VALUE";

    private final String name;
    private final long startValue;
    private final long increment;
    private final long minValue;
    private final long maxValue;
    private final boolean cycle;
    private final int cacheSize;
    private long highWater;

    public Sequence(String name, long startValue, long increment, long minValue,
                    long maxValue, boolean cycle, int cacheSize) {
        this(name, startValue, increment, minValue, maxValue, cycle, cacheSize, startValue - increment);
    }

    public Sequence(String name, long startValue, long increment, long minValue,
                    long maxValue, boolean cycle, int cacheSize, long highWater) {
        if (name == null || name.isBlank()) {
            throw new IllegalArgumentException("Sequence name is required");
        }
        if (increment == 0) {
            throw new IllegalArgumentException("Sequence INCREMENT BY must not be zero");
        }
        if (minValue > startValue || startValue > maxValue) {
            throw new IllegalArgumentException("Sequence START WITH must be between MINVALUE and MAXVALUE");
        }
        if (cacheSize < 1) {
            throw new IllegalArgumentException("Sequence CACHE must be at least 1");
        }
        this.name = name;
        this.startValue = startValue;
        this.increment = increment;
        this.minValue = minValue;
        this.maxValue = maxValue;
        this.cycle = cycle;
        this.cacheSize = cacheSize;
        this.highWater = highWater;
    }

    public record Block(long first, long last) {
    }

    public synchronized Block reserve(int count) {
        int size = Math.max(1, count);
        long first = highWater + increment;
        boolean beyond = increment > 0 ? first > maxValue : first < minValue;
        if (beyond && cycle) {
            first = startValue;
        } else if (beyond) {
            throw new IllegalArgumentException(increment > 0
                    ? "Sequence '" + name + "' reached MAXVALUE " + maxValue
                    : "Sequence '" + name + "' reached MINVALUE " + minValue);
        }
        long last = first + (long) (size - 1) * increment;
        if (increment > 0 && last > maxValue) {
            last = maxValue - Math.floorMod(maxValue - first, increment);
        } else if (increment < 0 && last < minValue) {
            last = minValue + Math.floorMod(first - minValue, -increment);
        }
        highWater = last;
        return new Block(first, last);
    }

    public String getName() {
        return name;
    }

    public long getStartValue() {
        return startValue;
    }

    public long getIncrement() {
        return increment;
    }

    public long getMinValue() {
        return minValue;
    }

    public long getMaxValue() {
        return maxValue;
    }

    public boolean isCycle() {
        return cycle;
    }

    public int getCacheSize() {
        return cacheSize;
    }

    public synchronized long getHighWater() {
        return highWater;
    }

    public Map<String, Object> toRow() {
        Map<String, Object> row = new java.util.HashMap<>();
        row.put(COL_NAME, name);
        row.put(COL_START, Long.toString(startValue));
        row.put(COL_INCREMENT, Long.toString(increment));
        row.put(COL_MIN, Long.toString(minValue));
        row.put(COL_MAX, Long.toString(maxValue));
        row.put(COL_CYCLE, Boolean.toString(cycle));
        row.put(COL_CACHE, Integer.toString(cacheSize));
        row.put(COL_CURRENT, Long.toString(highWater));
        return row;
    }

    public static Sequence fromRow(Map<String, Object> row) {
        if (row == null) {
            return null;
        }
        try {
            String name = (String) row.get(COL_NAME);
            if (name == null || name.isBlank()) {
                return null;
            }
            long start = Long.parseLong(String.valueOf(row.get(COL_START)));
            long increment = Long.parseLong(String.valueOf(row.get(COL_INCREMENT)));
            long min = Long.parseLong(String.valueOf(row.get(COL_MIN)));
            long max = Long.parseLong(String.valueOf(row.get(COL_MAX)));
            boolean cycle = Boolean.parseBoolean(String.valueOf(row.get(COL_CYCLE)));
            int cache = Integer.parseInt(String.valueOf(row.get(COL_CACHE)));
            String current = String.valueOf(row.get(COL_CURRENT));
            long high = current == null || current.isBlank() ? start - increment : Long.parseLong(current);
            return new Sequence(name, start, increment, min, max, cycle, cache, high);
        } catch (RuntimeException e) {
            return null;
        }
    }
}
