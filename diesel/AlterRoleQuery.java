package diesel;

/**
 * Executes {@code ALTER ROLE <name> [WITH] BYPASSRLS|NOBYPASSRLS}
 * (prompt4 #121) through the database's user store.
 */
class AlterRoleQuery implements Query<String> {
    private final String roleName;
    private final boolean bypassRls;

    AlterRoleQuery(String roleName, boolean bypassRls) {
        this.roleName = roleName;
        this.bypassRls = bypassRls;
    }

    String getRoleName() {
        return roleName;
    }

    boolean isBypassRls() {
        return bypassRls;
    }

    @Override
    public String execute(Table table) {
        return table.getDatabase().executeAlterRole(this);
    }
}
