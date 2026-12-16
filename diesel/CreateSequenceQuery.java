package diesel;

public final class CreateSequenceQuery implements Query<Void> {
    private final String name;
    private final long startValue;
    private final long increment;
    private final long minValue;
    private final long maxValue;
    private final boolean cycle;
    private final int cacheSize;

    public CreateSequenceQuery(String name) {
        this(name, 1, 1, Long.MIN_VALUE, Long.MAX_VALUE, false, 1);
    }

    public CreateSequenceQuery(String name, long startValue, long increment) {
        this(name, startValue, increment, Long.MIN_VALUE, Long.MAX_VALUE, false, 1);
    }

    public CreateSequenceQuery(String name, long startValue, long increment,
                               long minValue, long maxValue, boolean cycle, int cacheSize) {
        if (name == null || name.isBlank()) {
            throw new IllegalArgumentException("CREATE SEQUENCE requires a sequence name");
        }
        this.name = name;
        this.startValue = startValue;
        this.increment = increment;
        this.minValue = minValue;
        this.maxValue = maxValue;
        this.cycle = cycle;
        this.cacheSize = cacheSize;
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

    @Override
    public Void execute(Table table) {
        throw new UnsupportedOperationException("CREATE SEQUENCE requires a Database context");
    }

    @Override
    public Void execute(Database database, long txid) {
        database.getSequenceManager().create(this);
        return null;
    }
}
