package diesel;

/** {@code SET max_parallel_workers = N} / {@code RESET max_parallel_workers} (prompt4 #132). */
final class SetMaxParallelWorkersQuery implements Query<String> {
    private final Integer workers;

    SetMaxParallelWorkersQuery(Integer workers) {
        this.workers = workers;
    }

    int getWorkers() {
        return workers;
    }

    boolean isReset() {
        return workers == null;
    }

    @Override
    public String execute(Table table) {
        throw new UnsupportedOperationException("SET max_parallel_workers requires a database");
    }
}
