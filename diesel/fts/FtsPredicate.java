package diesel.fts;

public final class FtsPredicate {

    private final String column;
    private final String expression;
    private final boolean implicitOr;

    public FtsPredicate(String column, String expression, boolean implicitOr) {
        this.column = column;
        this.expression = expression;
        this.implicitOr = implicitOr;
    }

    public String column() {
        return column;
    }

    public String expression() {
        return expression;
    }

    public boolean implicitOr() {
        return implicitOr;
    }

    public TsQuery compile(Language language) {
        return TsQueryParser.parse(expression, language, implicitOr);
    }

    @Override
    public String toString() {
        return column + (implicitOr ? " @@ " : " !@ ") + "'" + expression.replace("'", "''") + "'";
    }
}
