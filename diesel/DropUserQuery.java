package diesel;

/**
 * Executes a DROP USER statement: removes an account and its role memberships
 * through the database's user store (prompt4 #144).
 *
 * @see Query
 * @see diesel.security.UserStore
 */
class DropUserQuery implements Query<String> {
    private final String userName;

    public DropUserQuery(String userName) {
        this.userName = userName;
    }

    public String getUserName() {
        return userName;
    }

    @Override
    public String execute(Table table) {
        return table.getDatabase().executeDropUser(this);
    }
}
