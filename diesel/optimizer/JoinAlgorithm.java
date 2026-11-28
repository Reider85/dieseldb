package diesel.optimizer;

public enum JoinAlgorithm {
    NESTED_LOOP,
    HASH,
    MERGE;

    public boolean executable() {
        return this != MERGE;
    }
}
