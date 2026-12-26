package diesel.fts;

public record FtsPredicate(String column, String expression, boolean implicitOr) {
    public TsQuery compile(Language language) {
        return TsQueryParser.parse(expression, language, implicitOr);
    }

    @Override
    public String toString() {
        return column + (implicitOr ? " @@ " : " !@ ") + "'" + expression.replace("'", "''") + "'";
    }
}
