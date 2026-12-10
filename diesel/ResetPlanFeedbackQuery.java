package diesel;

/**
 * {@code RESET PLAN FEEDBACK} (prompt4 #131). Clears the persisted cardinality
 * feedback used to correct CBO estimates. Execution is handled by Database.
 */
final class ResetPlanFeedbackQuery implements Query<String> {
    @Override
    public String execute(Table table) {
        throw new UnsupportedOperationException("RESET PLAN FEEDBACK requires a database");
    }
}
