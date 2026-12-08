package diesel;

/**
 * {@code SET [SESSION] TENANT_ID = '<name>'} / {@code RESET TENANT_ID}
 * (prompt4 #121). A null tenant means RESET TENANT_ID.
 */
final class SetTenantQuery implements Query<String> {
    private final String tenantId;

    SetTenantQuery(String tenantId) {
        this.tenantId = tenantId;
    }

    String getTenantId() {
        return tenantId;
    }

    boolean isReset() {
        return tenantId == null;
    }

    @Override
    public String execute(Table table) {
        throw new UnsupportedOperationException("SET TENANT_ID requires a session");
    }
}
