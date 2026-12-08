package diesel;

/**
 * {@code SET ROLE <name>} / {@code SET ROLE NONE} / {@code RESET ROLE}
 * (prompt4 #121). A null role name means RESET ROLE.
 */
final class SetRoleQuery implements Query<String> {
    private final String roleName;

    SetRoleQuery(String roleName) {
        this.roleName = roleName;
    }

    String getRoleName() {
        return roleName;
    }

    boolean isReset() {
        return roleName == null;
    }

    @Override
    public String execute(Table table) {
        throw new UnsupportedOperationException("SET ROLE requires a session");
    }
}
