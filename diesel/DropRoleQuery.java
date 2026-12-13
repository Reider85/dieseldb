package diesel;

/**
 * Executes a DROP ROLE statement: removes a role, its memberships and its
 * privileges through the database's user store (prompt4 #144).
 *
 * @see Query
 * @see diesel.security.UserStore
 */
class DropRoleQuery implements Query<String> {
    private final String roleName;

    public DropRoleQuery(String roleName) {
        this.roleName = roleName;
    }

    public String getRoleName() {
        return roleName;
    }

    @Override
    public String execute(Table table) {
        return table.getDatabase().executeDropRole(this);
    }
}
