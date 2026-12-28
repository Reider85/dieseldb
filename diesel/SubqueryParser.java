package diesel;

import java.util.*;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

/**
 * Parser for queries containing subqueries.
 *
 * <p>It detects whether a query contains a subquery and, when it does, parses
 * the whole statement by wrapping the inner {@link QueryParser} results into
 * executable {@link Query} objects (scalar subqueries in the SELECT/WHERE/
 * HAVING clauses and IN-lists, correlated and non-correlated). Queries without
 * subqueries are delegated to {@link QueryParser} unchanged.
 *
 * @see QueryParser
 * @see Query
 */
public class SubqueryParser {
    private final SubqueryResolver resolver = new SubqueryResolver();
    private static final Logger LOGGER = LoggerFactory.getLogger(SubqueryParser.class);
    private static final String QUOTED_IDENTIFIER_PATTERN = "\"[^\"]*\"";
    private static final String SIMPLE_IDENTIFIER_PATTERN = "[a-z_]\\w*";
    private static final String IDENTIFIER_PATTERN = "(?:" + QUOTED_IDENTIFIER_PATTERN + "|" + SIMPLE_IDENTIFIER_PATTERN + ")";
    private static final String QUALIFIED_IDENTIFIER_PATTERN = IDENTIFIER_PATTERN + "(?:\\." + IDENTIFIER_PATTERN + ")*+";

    // Prompt 14 (java:S5843): the first three probe patterns are replaced by String
    // methods (startsWith/contains) in isInSubqueryPattern(). Only the anchored
    // LIMIT/OFFSET tail remains a regex (it is not a start/contain check).
    private static final Pattern IN_SUBQUERY_TAIL = Pattern.compile(
            "(?i)(?:\\s+LIMIT\\s+\\d+(?:\\s+OFFSET\\s+\\d+)?)?$", Pattern.DOTALL);

    private final QueryParser queryParser;

    /**
     * Creates a subquery parser backed by an internal {@link QueryParser}.
     */
    public SubqueryParser() {
        this.queryParser = new QueryParser();
    }

    private static String unquoteIdentifier(String identifier) {
        return SqlParsingUtils.unquoteIdentifier(identifier);
    }

    private static String unquoteQualifiedIdentifier(String identifier) {
        return SqlParsingUtils.unquoteQualifiedIdentifier(identifier);
    }

    /**
     * Parses a query, handling its subqueries when present.
     *
     * @param query    the SQL query to parse
     * @param database the database the query will run against
     * @return the parsed query object
     * @throws IllegalArgumentException if the query is unsupported
     */
    @SuppressWarnings("unchecked")
    public <T> Query<T> parse(String query, Database database) {
        // Prompt 22 (java:S2259): a null query would NPE inside the delegated
        // QueryParser.parse call; reject it here with the same contract.
        if (query == null) {
            throw new IllegalArgumentException(ErrorMessages.QUERY_NULL);
        }
        LOGGER.info("Parsing query: {}", query);
        String normalizedQuery = normalizeQueryString(query).trim();

        if (!containsSubquery(normalizedQuery)) {
            LOGGER.debug("No subqueries found, delegating to QueryParser: {}", query);
            return queryParser.parse(query, database);
        }

        LOGGER.debug("Subqueries detected, parsing with SubqueryParser: {}", query);
        try {
            if (normalizedQuery.toUpperCase().startsWith(SqlKeywords.SELECT)) {
                // Проверяем, является ли весь запрос SELECT ... WHERE ... IN (SELECT ...)
                if (isInSubqueryPattern(normalizedQuery)) {
                    LOGGER.debug("Detected IN-subquery pattern, using custom parsing");
                    return (Query<T>) parseSelectQuery(query, database);
                }
                return (Query<T>) parseSelectQuery(query, database);
            } else {
                LOGGER.debug("Non-SELECT query, delegating to QueryParser: {}", query);
                return queryParser.parse(query, database);
            }
        } catch (IllegalArgumentException e) {
            LOGGER.error("Failed to parse query: {}, Error: {}", query, e.getMessage());
            throw e;
        }
    }

    /**
     * Returns whether the whole query matches the shape
     * {@code SELECT ... WHERE ... IN (SELECT ...)} with an optional trailing
     * {@code LIMIT [OFFSET]}.
     *
     * <p>Prompt 12/14 (java:S5843): the original monolithic regex had complexity 46.
     * It is decomposed here into simple probes — the first three are now String
     * methods (startsWith/contains) with only the anchored LIMIT/OFFSET tail as a regex.
     *
     * @param query the normalized SQL query to inspect
     * @return true when the query is a SELECT with an IN-subquery in its WHERE
     */
    private static boolean isInSubqueryPattern(String query) {
        // Prompt 14 (java:S5843): replace the three regex probes with equivalent
        // String methods. The query is already whitespace-normalized, so the
        // single-space strings match the original \s+ boundaries exactly.
        String uq = query.toUpperCase();
        return uq.startsWith(SqlKeywords.SELECT + " ")
                && uq.contains(SqlKeywords.WHERE + " ")
                && uq.contains("IN (SELECT")
                && IN_SUBQUERY_TAIL.matcher(query).matches();
    }

    /**
     * Returns whether the query contains a subquery, detected by the presence
     * of an opening parenthesis followed by the SELECT keyword.
     *
     * @param query the SQL query to inspect
     * @return true when the query contains a {@code (SELECT ...)} subquery
     */
    public boolean containsSubquery(String query) {
        // Prompt 22 (java:S2259): a null query cannot contain a subquery.
        if (query == null) {
            return false;
        }
        Pattern subqueryPattern = Pattern.compile("(?i)\\(\\s*SELECT\\b", Pattern.DOTALL);
        Matcher matcher = subqueryPattern.matcher(query);
        return matcher.find();
    }

    private String normalizeQueryString(String query) {
        if (query == null || query.isEmpty()) {
            return "";
        }
        // Prompt 4 #49 (R3-013c): rewrites apply only outside single-quoted
        // string literals so ON-clause literals keep their case and contents
        // (parity with QueryParser.normalizeQueryString).
        String normalized = SqlParsingUtils.mapOutsideSingleQuotes(query.trim(), seg -> seg
                .replaceAll(SubqueryConstants.WHITESPACE_PATTERN, SubqueryConstants.SINGLE_SPACE)
                .replaceAll("(<>|!=|>=|<=|=|>|<)", " $1 ")
                .replaceAll("(?i)\\s*\\(\\s*SELECT\\b", " (SELECT")
                .replaceAll("(?i)(\\))\\s*(CROSS\\s+APPLY|OUTER\\s+APPLY|LATERAL|CROSS\\s+JOIN\\s+LATERAL|INNER\\s+JOIN\\s+LATERAL|JOIN\\s+LATERAL|LIMIT|WHERE|ORDER\\s+BY|GROUP\\s+BY|HAVING|AS|LEFT\\s+OUTER\\s+JOIN|RIGHT\\s+OUTER\\s+JOIN|FULL\\s+OUTER\\s+JOIN|INNER\\s+JOIN|LEFT\\s+JOIN|RIGHT\\s+JOIN|FULL\\s+JOIN|CROSS\\s+JOIN)", "$1 $2")
                .replaceAll("\\s*;", "")
                .replaceAll(SubqueryConstants.WHITESPACE_PATTERN, SubqueryConstants.SINGLE_SPACE));
        LOGGER.trace("Normalized query: {}", normalized);
        return normalized;
    }

    private Query<List<Map<String, Object>>> parseSelectQuery(String originalQuery, Database database) {
        int fromIndex = findMainFromClause(originalQuery);
        if (fromIndex == -1) {
            throw new IllegalArgumentException("Invalid SELECT query: missing FROM clause");
        }

        String selectPartOriginal = originalQuery.substring(originalQuery.toUpperCase().indexOf(SqlKeywords.SELECT) + 6, fromIndex).trim();
        String tableAndJoinsOriginal = originalQuery.substring(fromIndex + 4).trim();

        QueryParser.SelectItems selectItems = parseSelectItems(selectPartOriginal, database);
        List<String> columns = selectItems.columns;
        List<QueryParser.AggregateFunction> aggregates = selectItems.aggregates;
        List<QueryParser.SubQuery> subQueries = selectItems.subQueries;
        List<QueryParser.WindowFunctionCall> windowFunctions = selectItems.windowFunctions;
        Map<String, String> columnAliases = selectItems.columnAliases;

        QueryParser.TableJoins tableJoins = parseTableAndJoins(tableAndJoinsOriginal, database);
        String tableName = tableJoins.tableName;
        String tableAlias = tableJoins.tableAlias;
        List<QueryParser.JoinInfo> joins = tableJoins.joins;
        Map<String, String> tableAliases = tableJoins.tableAliases;
        Map<String, Class<?>> combinedColumnTypes = tableJoins.combinedColumnTypes;
        for (diesel.expression.sql.SqlMarker sqlMarker : selectItems.sqlMarkers) {
            Class<?> type = diesel.expression.sql.CanonicalSqlRewriter.markerType(sqlMarker.expressionText());
            combinedColumnTypes.put(sqlMarker.key(), type);
            combinedColumnTypes.put(tableName + "." + sqlMarker.key(), type);
        }
        for (String alias : columnAliases.values()) {
            combinedColumnTypes.putIfAbsent(alias, Object.class);
            combinedColumnTypes.putIfAbsent(tableName + "." + alias, Object.class);
        }

        ParseContext ctx = new ParseContext(tableName, database, originalQuery, false,
                combinedColumnTypes, tableAliases, columnAliases);
        QueryParser.AdditionalClauses clauses = parseAdditionalClauses(tableAndJoinsOriginal, ctx, aggregates, subQueries);
        List<QueryParser.Condition> conditions = clauses.conditions;
        List<String> groupBy = clauses.groupBy;
        List<QueryParser.HavingCondition> havingConditions = clauses.havingConditions;
        List<QueryParser.OrderByInfo> orderBy = clauses.orderBy;
        Integer limit = clauses.limit;
        Integer offset = clauses.offset;

        LOGGER.info("Parsed SELECT query: table={}, columns={}, aggregates={}, joins={}, conditions={}",
                tableName, columns, aggregates, joins, conditions);

        SelectQuery selectQuery = SelectQuery.builder()
                .tableName(tableName)
                .tableAlias(tableAlias)
                .columns(columns)
                .aggregates(aggregates)
                .windowFunctions(windowFunctions)
                .joins(joins)
                .conditions(conditions)
                .groupBy(groupBy)
                .havingConditions(havingConditions)
                .orderBy(orderBy)
                .limit(limit)
                .offset(offset)
                .tableAliases(columnAliases)
                .extraTableAliases(tableAliases)
                .columnTypes(combinedColumnTypes)
                .groupBySubQueries(clauses.groupBySubQueries)
                .sqlMarkers(selectItems.sqlMarkers)
                .build();
        selectQuery.setDerivedMainTable(tableJoins.derivedMainTable);
        return selectQuery;
    }

    private int trySkipStringOrIdentifierLiteral(String query, int currentPos) {
        Matcher quotedStringMatcher = Pattern.compile(SubqueryConstants.QUOTED_STRING_PATTERN).matcher(query).region(currentPos, query.length());
        if (quotedStringMatcher.lookingAt()) {
            return quotedStringMatcher.end();
        }
        Matcher quotedIdentifierMatcher = Pattern.compile(QUOTED_IDENTIFIER_PATTERN).matcher(query).region(currentPos, query.length());
        if (quotedIdentifierMatcher.lookingAt()) {
            return quotedIdentifierMatcher.end();
        }
        return -1;
    }

    private int trySkipSubqueryClause(String query, int currentPos) {
        Matcher subqueryMatcher = Pattern.compile("\\(\\s*SELECT\\b", Pattern.DOTALL).matcher(query).region(currentPos, query.length());
        if (subqueryMatcher.lookingAt()) {
            int endPos = findMatchingClosingParen(query, currentPos + 1);
            if (endPos == -1) {
                return -2;
            }
            return endPos + 1;
        }
        return -1;
    }

    private record MainFromStep(int nextPos, int bracketDepth, int fromIndex) {}

    private int findMainFromClause(String query) {
        int bracketDepth = 0;
        int currentPos = 0;
        boolean inQuotes = false;
        Pattern fromPattern = Pattern.compile("(?i)\\bFROM\\b");

        while (currentPos < query.length()) {
            int literalEnd = trySkipStringOrIdentifierLiteral(query, currentPos);
            if (literalEnd != -1) {
                currentPos = literalEnd;
            } else if (query.charAt(currentPos) == '\'') {
                inQuotes = !inQuotes;
                currentPos++;
            } else if (inQuotes) {
                currentPos++;
            } else {
                MainFromStep step = advanceMainFromPosition(query, currentPos, bracketDepth, fromPattern);
                if (step.nextPos() == -1 || step.fromIndex() != -1) {
                    return step.fromIndex();
                }
                currentPos = step.nextPos();
                bracketDepth = step.bracketDepth();
            }
        }
        return -1;
    }

    private MainFromStep advanceMainFromPosition(String query, int currentPos, int bracketDepth, Pattern fromPattern) {
        int subqueryEnd = trySkipSubqueryClause(query, currentPos);
        if (subqueryEnd == -2) {
            return new MainFromStep(-1, bracketDepth, -1);
        }
        if (subqueryEnd != -1) {
            return new MainFromStep(subqueryEnd, bracketDepth, -1);
        }
        char c = query.charAt(currentPos);
        if (c == '(') {
            return new MainFromStep(currentPos + 1, bracketDepth + 1, -1);
        }
        if (c == ')') {
            int nextDepth = bracketDepth - 1;
            return nextDepth < 0
                    ? new MainFromStep(-1, bracketDepth, -1)
                    : new MainFromStep(currentPos + 1, nextDepth, -1);
        }
        if (bracketDepth == 0 && fromPattern.matcher(query).region(currentPos, query.length()).lookingAt()) {
            return new MainFromStep(currentPos, bracketDepth, currentPos);
        }
        return new MainFromStep(currentPos + 1, bracketDepth, -1);
    }

     private int findMatchingClosingParen(String query, int startPos) {
         int[] depth = {1};
         boolean[] inQuotes = {false};
         int[] result = {-1};
         IntStream.range(startPos, query.length()).forEach(i -> {
             char c = query.charAt(i);
             if (c == '\'') {
                 inQuotes[0] = !inQuotes[0];
             } else if (!inQuotes[0]) {
                 if (c == '(') {
                     depth[0]++;
                 } else if (c == ')') {
                     depth[0]--;
                     if (depth[0] == 0 && result[0] == -1) {
                         result[0] = i;
                     }
                 }
             }
         });
         return result[0];
     }

    private QueryParser.SelectItems parseSelectItems(String selectPart, Database database) {
        return resolver.classifySelectItems(selectPart, database);
    }

    private QueryParser.TableJoins parseTableAndJoins(String tableAndJoins, Database database) {
        String normalized = normalizeQueryString(tableAndJoins).trim();
        List<QueryParser.JoinInfo> joins = new ArrayList<>();
        String tableName;
        String tableAlias = null;
        Map<String, String> tableAliases = new HashMap<>();

        List<String> joinParts = splitTopLevelJoinParts(normalized);

        String mainTablePart = joinParts.get(0).trim();
        Table derivedMainTable = null;
        Map<String, Class<?>> combinedColumnTypes;

        MainTableParseResult mainResult = parseMainTable(mainTablePart, database);
        tableName = mainResult.tableName();
        tableAlias = mainResult.tableAlias();
        combinedColumnTypes = mainResult.columnTypes();
        derivedMainTable = mainResult.derivedTable();
        tableAliases.putAll(mainResult.tableAliases());

        String mainTableName = tableName;
        for (int i = 1; i < joinParts.size() - 1; i += 2) {
            tableName = processJoinPart(joinParts, i, tableName, database, tableAliases, combinedColumnTypes, joins);
        }

        return new QueryParser.TableJoins(mainTableName, tableAlias, joins, tableAliases, combinedColumnTypes, derivedMainTable);
    }

    private record MainTableParseResult(String tableName, String tableAlias,
                                        Map<String, Class<?>> columnTypes, Map<String, String> tableAliases,
                                        Table derivedTable) {}

    private MainTableParseResult parseMainTable(String mainTablePart, Database database) {
        if (isDerivedTablePart(mainTablePart)) {
            return parseDerivedMainTable(mainTablePart, database);
        }
        return parseRegularMainTable(mainTablePart, database);
    }

    private MainTableParseResult parseDerivedMainTable(String mainTablePart, Database database) {
        String[] derived = parseDerivedTablePart(mainTablePart);
        String subQueryStr = derived[0];
        String alias = derived[1];
        LOGGER.info("Parsed derived main table: subquery={}, alias={}", subQueryStr, alias);
        Table virtualTable = materializeDerivedTable(subQueryStr, alias, database);
        String tableName = alias != null ? alias : virtualTable.getName();
        Map<String, String> tableAliases = new HashMap<>();
        tableAliases.put(tableName, tableName);
        return new MainTableParseResult(tableName, tableName, new HashMap<>(virtualTable.getColumnTypes()), tableAliases, virtualTable);
    }

    private MainTableParseResult parseRegularMainTable(String mainTablePart, Database database) {
        String[] mainTableTokens = mainTablePart.split(SubqueryConstants.WHITESPACE_PATTERN);
        String tableName = unquoteIdentifier(mainTableTokens[0].trim());
        String tableAlias = null;
        if (mainTableTokens.length > 1) {
            tableAlias = unquoteIdentifier(mainTableTokens[mainTableTokens.length - 1].trim());
        }
        Map<String, String> tableAliases = new HashMap<>();
        if (tableAlias != null) {
            tableAliases.put(tableAlias, tableName);
        }

        Table mainTable = database.getTable(tableName);
        if (mainTable == null) {
            throw new IllegalArgumentException(ErrorMessages.TABLE_NOT_FOUND_PREFIX + tableName);
        }

        Map<String, Class<?>> combinedColumnTypes = new HashMap<>(mainTable.getColumnTypes());
        tableAliases.put(tableName, tableName);
        return new MainTableParseResult(tableName, tableAlias, combinedColumnTypes, tableAliases, null);
    }

    private String processJoinPart(List<String> joinParts, int index, String currentTableName,
                                   Database database, Map<String, String> tableAliases,
                                   Map<String, Class<?>> combinedColumnTypes,
                                   List<QueryParser.JoinInfo> joins) {
        String joinTypeStr = joinParts.get(index).toUpperCase();
        String joinPart = joinParts.get(index + 1).trim();
        LOGGER.trace("Processing join part: {}", joinPart);
        QueryParser.JoinType joinType = parseJoinType(joinTypeStr);

        int onIndex = findOnClausePosition(joinPart);
        String joinTablePart = onIndex == -1 ? joinPart : joinPart.substring(0, onIndex).trim();
        String onClause = extractOnClause(joinPart);
        LOGGER.trace("Extracted onClause: {}", onClause);

        if (QueryParser.isCorrelatedSubqueryJoin(joinType)) {
            return parseCorrelatedSubqueryJoin(joinType, joinPart, currentTableName, tableAliases,
                    combinedColumnTypes, joins);
        }

        String[] joinTableTokens = joinTablePart.split(SubqueryConstants.WHITESPACE_PATTERN);
        String joinTableName = unquoteIdentifier(joinTableTokens[0].trim());
        String joinTableAlias = null;
        if (joinTableTokens.length > 1) {
            joinTableAlias = unquoteIdentifier(joinTableTokens[joinTableTokens.length - 1].trim());
        }
        if (joinTableAlias != null) {
            tableAliases.put(joinTableAlias, joinTableName);
        }

        Table joinTable = database.getTable(joinTableName);
        if (joinTable == null) {
            throw new IllegalArgumentException("Join table not found: " + joinTableName);
        }
        combinedColumnTypes.putAll(joinTable.getColumnTypes());
        tableAliases.put(joinTableName, joinTableName);

        List<QueryParser.Condition> onConditions = parseOnConditions(new OnConditionsSpec(joinType,
                onClause, currentTableName, joinTableName, database, combinedColumnTypes,
                tableAliases, joinPart));

        joins.add(new QueryParser.JoinInfo(currentTableName, joinTableName, joinTableAlias, null, null, joinType, onConditions));
        return joinTableName;
    }

    private String parseCorrelatedSubqueryJoin(QueryParser.JoinType joinType, String joinPart,
                                               String currentTableName, Map<String, String> tableAliases,
                                               Map<String, Class<?>> combinedColumnTypes,
                                               List<QueryParser.JoinInfo> joins) {
        if (findOnClausePosition(joinPart) != -1) {
            throw new IllegalArgumentException(joinType + " does not support ON clause: " + joinPart);
        }
        int clauseEnd = findNextClausePosition(joinPart, 0);
        String correlatedPart = joinPart.substring(0, clauseEnd).trim();
        String[] derived = parseDerivedTablePart(correlatedPart);
        String subQuery = derived[0];
        String alias = derived[1];
        if (alias == null) {
            throw new IllegalArgumentException(joinType + " subquery requires an alias: " + correlatedPart);
        }
        tableAliases.put(alias, alias);
        registerLateralColumns(subQuery, alias, combinedColumnTypes);
        joins.add(new QueryParser.JoinInfo(new QueryParser.JoinInfo.JoinInfoSpec(currentTableName,
                alias, alias, null, null, joinType, new ArrayList<>(), subQuery)));
        return alias;
    }

    private void registerLateralColumns(String subQuery, String alias, Map<String, Class<?>> combinedColumnTypes) {
        int fromIndex = findMainFromClause(subQuery);
        if (fromIndex < 0) {
            return;
        }
        String selectPart = subQuery.substring(SqlKeywords.SELECT.length(), fromIndex).trim();
        Pattern columnNamePattern = Pattern.compile("(?i)(?:AS\\s+)?([A-Z_]\\w*)\\s*$");
        for (String item : resolver.splitCommaSeparatedItems(selectPart)) {
            Matcher matcher = columnNamePattern.matcher(item.trim());
            if (matcher.find()) {
                combinedColumnTypes.put(alias + "." + matcher.group(1), Object.class);
            }
        }
    }

    private record OnConditionsSpec(QueryParser.JoinType joinType, String onClause,
                                    String tableName, String joinTableName,
                                    Database database, Map<String, Class<?>> combinedColumnTypes,
                                    Map<String, String> tableAliases, String joinPart) {
    }

    private List<QueryParser.Condition> parseOnConditions(OnConditionsSpec args) {
        if (args.joinType() == QueryParser.JoinType.CROSS || args.onClause().isEmpty()) {
            return new ArrayList<>();
        }
        List<QueryParser.Condition> onConditions = parseConditions(args.onClause(),
                new ParseContext(args.tableName(), args.database(), args.joinPart(), true,
                        args.combinedColumnTypes(), args.tableAliases(), new HashMap<>()));
        for (QueryParser.Condition cond : onConditions) {
            validateJoinCondition(cond, args.tableName(), args.joinTableName(), args.tableAliases());
        }
        return onConditions;
    }

    /**
     * Splits a FROM-clause string on top-level JOIN keywords (INNER JOIN, LEFT
     * JOIN, ...) while ignoring occurrences that appear inside a parenthesized
     * derived table or a quoted string. A naive regex split would truncate a
     * derived table such as {@code (SELECT ... INNER JOIN ...)} at the inner
     * JOIN and leave its parentheses unbalanced.
     *
     * @param normalized the whitespace-normalized FROM clause
     * @return an alternating list of table parts and join keywords
     */
    private List<String> splitTopLevelJoinParts(String normalized) {
        List<String> parts = new ArrayList<>();
        int parenDepth = 0;
        int lastEnd = 0;
        int pos = 0;
        while (pos < normalized.length()) {
            char c = normalized.charAt(pos);
            if (c == '\'') {
                int quoteEnd = normalized.indexOf('\'', pos + 1);
                pos = (quoteEnd == -1 ? normalized.length() : quoteEnd + 1);
            } else if (c == '(') {
                parenDepth++;
                pos++;
            } else if (c == ')') {
                parenDepth--;
                pos++;
            } else if (parenDepth > 0) {
                pos++;
            } else {
                String keyword = matchJoinKeywordAt(normalized, pos);
                if (keyword != null) {
                    parts.add(normalized.substring(lastEnd, pos).trim());
                    parts.add(keyword.trim());
                    pos += keyword.trim().length();
                    lastEnd = pos;
                } else {
                    pos++;
                }
            }
        }
        parts.add(normalized.substring(lastEnd).trim());
        return parts;
    }

    /**
     * Returns the JOIN keyword (with surrounding spaces trimmed) located at
     * position {@code pos} of {@code normalized}, or null when none starts
     * there. Recognizes the six supported join forms, matching the longest
     * keyword first.
     */
    private String matchJoinKeywordAt(String normalized, int pos) {
        String[] keywords = {SqlKeywords.CROSS_APPLY, SqlKeywords.OUTER_APPLY,
                SqlKeywords.CROSS_JOIN_LATERAL, SqlKeywords.INNER_JOIN_LATERAL,
                SqlKeywords.JOIN_LATERAL, SqlKeywords.LEFT_OUTER_JOIN, SqlKeywords.RIGHT_OUTER_JOIN,
                SqlKeywords.FULL_OUTER_JOIN, SqlKeywords.INNER_JOIN, SqlKeywords.LEFT_JOIN,
                SqlKeywords.RIGHT_JOIN, SqlKeywords.FULL_JOIN, SqlKeywords.CROSS_JOIN, SqlKeywords.JOIN};
        for (String keyword : keywords) {
            if (pos + keyword.length() <= normalized.length()
                    && normalized.regionMatches(true, pos, keyword, 0, keyword.length())
                    && (pos == 0 || Character.isWhitespace(normalized.charAt(pos - 1)))) {
                int end = pos + keyword.length();
                if (end == normalized.length() || Character.isWhitespace(normalized.charAt(end))) {
                    return keyword;
                }
            }
        }
        return null;
    }

    /**
     * Returns whether the main-table part of the FROM clause is a derived
     * table, i.e. a parenthesized {@code (SELECT ...)} expression.
     *
     * @param mainTablePart the trimmed first FROM element
     * @return true when the element opens with a parenthesized SELECT
     */
    private boolean isDerivedTablePart(String mainTablePart) {
        String trimmed = mainTablePart.trim();
        return trimmed.startsWith("(") && trimmed.substring(1).trim().toUpperCase().startsWith(SqlKeywords.SELECT);
    }

    /**
     * Splits a derived-table FROM element into the inner subquery text and its
     * alias (or null when no alias was given).
     *
     * @param mainTablePart the trimmed first FROM element
     * @return a two-element array {@code [subQuery, alias]}
     */
    private String[] parseDerivedTablePart(String mainTablePart) {
        int closeParen = findMatchingClosingParen(mainTablePart, 1);
        if (closeParen == -1) {
            throw new IllegalArgumentException("Invalid derived table: unbalanced parentheses in " + mainTablePart);
        }
        String subQuery = mainTablePart.substring(1, closeParen).trim();
        String rest = mainTablePart.substring(closeParen + 1).trim();
        String alias = null;
        if (!rest.isEmpty()) {
            String[] tokens = rest.split(SubqueryConstants.WHITESPACE_PATTERN);
            if (tokens[0].equalsIgnoreCase(SqlKeywords.AS) && tokens.length > 1) {
                alias = unquoteIdentifier(tokens[1]);
            } else {
                alias = unquoteIdentifier(tokens[tokens.length - 1]);
            }
        }
        return new String[]{subQuery, alias};
    }

    /**
     * Executes a derived-table subquery and materializes its result into an
     * in-memory virtual table that the outer query can scan like a real table.
     * Column names come from the result rows; column types are inferred from
     * the first non-null value of each column.
     *
     * @param subQuery the inner SELECT text
     * @param alias    the derived table alias, or null
     * @param database the owning database
     * @return the populated virtual table
     */
    private Table materializeDerivedTable(String subQuery, String alias, Database database) {
        Object result = database.executeQuery(subQuery, null);
        if (!(result instanceof List<?> rawRows)) {
            throw new IllegalArgumentException("Derived table subquery must return a row set: " + subQuery);
        }
        List<Map<String, Object>> rows = new ArrayList<>();
        Map<String, Class<?>> columnTypes = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
        collectDerivedTableRows(rawRows, rows, columnTypes, subQuery);

        String tableName = alias != null ? alias : "DERIVED_" + Math.abs(subQuery.hashCode());
        List<String> columns = new ArrayList<>();
        if (!rows.isEmpty()) {
            columns.addAll(rows.get(0).keySet());
        }
        completeDerivedColumns(columns, columnTypes);

        Table virtualTable = new Table(database, tableName, columns, columnTypes, null, null);
        for (Map<String, Object> row : rows) {
            virtualTable.addRow(row);
        }
        LOGGER.info("Materialized derived table {} with {} rows and columns {}",
                tableName, rows.size(), columns);
        return virtualTable;
    }

    private void collectDerivedTableRows(List<?> rawRows, List<Map<String, Object>> rows,
                                         Map<String, Class<?>> columnTypes, String subQuery) {
        for (Object raw : rawRows) {
            if (!(raw instanceof Map<?, ?> m)) {
                throw new IllegalArgumentException("Derived table subquery returned a non-row result: " + subQuery);
            }
            @SuppressWarnings("unchecked")
            Map<String, Object> row = (Map<String, Object>) m;
            rows.add(row);
            inferDerivedColumnTypes(row, columnTypes);
        }
    }

    private void inferDerivedColumnTypes(Map<String, Object> row, Map<String, Class<?>> columnTypes) {
        for (Map.Entry<String, Object> entry : row.entrySet()) {
            Class<?> type = columnTypes.get(entry.getKey());
            if (type == null && entry.getValue() != null) {
                columnTypes.put(entry.getKey(), entry.getValue().getClass());
            }
        }
    }

    private void completeDerivedColumns(List<String> columns, Map<String, Class<?>> columnTypes) {
        for (String column : new ArrayList<>(columns)) {
            if (!columnTypes.containsKey(column)) {
                columnTypes.put(column, String.class);
            }
        }
        for (String column : new ArrayList<>(columnTypes.keySet())) {
            if (!columns.contains(column)) {
                columns.add(column);
            }
        }
    }

    private QueryParser.JoinType parseJoinType(String joinTypeStr) {
        return switch (joinTypeStr.toUpperCase()) {
            case SqlKeywords.JOIN, SqlKeywords.INNER_JOIN -> QueryParser.JoinType.INNER;
            case SqlKeywords.LEFT_JOIN -> QueryParser.JoinType.LEFT_OUTER;
            case SqlKeywords.RIGHT_JOIN -> QueryParser.JoinType.RIGHT_OUTER;
            case SqlKeywords.FULL_JOIN, SqlKeywords.FULL_OUTER_JOIN -> QueryParser.JoinType.FULL_OUTER;
            case SqlKeywords.LEFT_OUTER_JOIN -> QueryParser.JoinType.LEFT_OUTER;
            case SqlKeywords.RIGHT_OUTER_JOIN -> QueryParser.JoinType.RIGHT_OUTER;
            case SqlKeywords.CROSS_JOIN -> QueryParser.JoinType.CROSS;
            case SqlKeywords.CROSS_JOIN_LATERAL, SqlKeywords.INNER_JOIN_LATERAL, SqlKeywords.JOIN_LATERAL ->
                    QueryParser.JoinType.LATERAL;
            case SqlKeywords.CROSS_APPLY -> QueryParser.JoinType.CROSS_APPLY;
            case SqlKeywords.OUTER_APPLY -> QueryParser.JoinType.OUTER_APPLY;
            default -> throw new IllegalArgumentException("Unsupported join type: " + joinTypeStr);
        };
    }

     private int findOnClausePosition(String joinPart) {
         boolean[] inQuotes = {false};
         int[] parenDepth = {0};
         int[] onIndex = {-1};
         IntStream.range(0, joinPart.length()).forEach(i -> {
             char c = joinPart.charAt(i);
             if (c == '\'') {
                 inQuotes[0] = !inQuotes[0];
             } else if (!inQuotes[0]) {
                 if (c == '(') {
                     parenDepth[0]++;
                 } else if (c == ')') {
                     parenDepth[0]--;
                 } else if (parenDepth[0] == 0
                         && i + 2 < joinPart.length()
                         && joinPart.substring(i, i + 2).toUpperCase().equals(SqlKeywords.ON)) {
                     onIndex[0] = i;
                 }
             }
         });
         return onIndex[0];
     }

    private String extractOnClause(String joinPart) {
        int onIndex = findOnClausePosition(joinPart);
        if (onIndex == -1) {
            return "";
        }
        int endIndex = findNextClausePosition(joinPart, onIndex + 2);
        return joinPart.substring(onIndex + 2, endIndex).trim();
    }

    private int findNextClausePosition(String joinPart, int startPos) {
        int parenDepth = 0;
        boolean inQuotes = false;
        Pattern clausePattern = Pattern.compile("(?i)\\b(WHERE|GROUP\\s+BY|ORDER\\s+BY|LIMIT)\\b");
        
        for (int i = startPos; i < joinPart.length(); i++) {
            char c = joinPart.charAt(i);
            if (c == '\'') {
                inQuotes = !inQuotes;
            } else if (!inQuotes) {
                if (c == '(') {
                    parenDepth++;
                } else if (c == ')') {
                    parenDepth--;
                } else if (parenDepth == 0) {
                    Matcher clauseMatcher = clausePattern.matcher(joinPart).region(i, joinPart.length());
                    if (clauseMatcher.lookingAt()) {
                        return i;
                    }
                }
            }
        }
        return joinPart.length();
    }

    private void validateJoinCondition(QueryParser.Condition cond, String leftTable, String rightTable, Map<String, String> tableAliases) {
        if (cond.isGrouped()) {
            for (QueryParser.Condition subCond : cond.subConditions) {
                validateJoinCondition(subCond, leftTable, rightTable, tableAliases);
            }
        } else if (cond.isColumnComparison()) {
            validateJoinColumnComparison(cond, leftTable, rightTable, tableAliases);
        } else if (cond.subQuery != null) {
            validateJoinSubqueryCondition(cond, leftTable, rightTable, tableAliases);
        } else {
            // Разрешаем другие типы условий (например, сравнение с константой)
            LOGGER.trace("Allowing non-column condition type: {}", cond);
        }
    }

    private void validateJoinColumnComparison(QueryParser.Condition cond, String leftTable, String rightTable,
                                              Map<String, String> tableAliases) {
        String leftPrefix = qualifiedColumnPrefix(cond.column);
        String rightPrefix = qualifiedColumnPrefix(cond.rightColumn);
        if (leftPrefix == null || rightPrefix == null) {
            throw new IllegalArgumentException("Join condition must reference qualified columns: " + cond);
        }
        String leftTableName = tableAliases.getOrDefault(leftPrefix, leftPrefix);
        String rightTableName = tableAliases.getOrDefault(rightPrefix, rightPrefix);
        boolean matchesDirect = leftTableName.equals(leftTable) && rightTableName.equals(rightTable);
        boolean matchesSwapped = leftTableName.equals(rightTable) && rightTableName.equals(leftTable);
        if (!matchesDirect && !matchesSwapped) {
            throw new IllegalArgumentException("Join condition must compare columns from " + leftTable + " and " + rightTable + SubqueryConstants.COLON_SPACE + cond);
        }
    }

    private static String qualifiedColumnPrefix(String column) {
        return column.contains(".") ? column.split(SubqueryConstants.DOT_SEPARATOR)[0] : null;
    }

    private void validateJoinSubqueryCondition(QueryParser.Condition cond, String leftTable, String rightTable,
                                               Map<String, String> tableAliases) {
        // Разрешаем подзапросы в ON-условиях
        String leftPrefix = qualifiedColumnPrefix(cond.column);
        String leftTableName = tableAliases.getOrDefault(leftPrefix, leftPrefix);
        if (!leftTableName.equals(leftTable) && !leftTableName.equals(rightTable)) {
            throw new IllegalArgumentException("Subquery condition must reference column from " + leftTable + " or " + rightTable + SubqueryConstants.COLON_SPACE + cond);
        }
    }

    private List<QueryParser.Condition> processWhereClause(String tableAndJoins, int whereIndex,
                                                              int groupByIndex, int orderByIndex, int limitIndex,
                                                              ParseContext ctx) {
        int[] clauseIndices = {groupByIndex, orderByIndex, limitIndex};
        int whereEndIndex = tableAndJoins.length();
        for (int idx : clauseIndices) {
            if (idx != -1 && idx > whereIndex && idx < whereEndIndex) {
                whereEndIndex = idx;
            }
        }
        String whereClause = tableAndJoins.substring(whereIndex, whereEndIndex).trim();
        Pattern wherePattern = Pattern.compile("(?i)^WHERE\\s+");
        Matcher whereMatcher = wherePattern.matcher(whereClause);
        if (!whereMatcher.find()) {
            LOGGER.warn("WHERE clause not found in substring: {}", whereClause);
            return new ArrayList<>();
        }
        String conditionStr = whereClause.substring(whereMatcher.end()).trim();
        LOGGER.trace("Raw extracted conditionStr: {}", conditionStr);
        Pattern limitPattern = Pattern.compile(SubqueryConstants.LIMIT_OFFSET_TAIL_PATTERN, Pattern.DOTALL);
        conditionStr = limitPattern.matcher(conditionStr).replaceAll("").trim();
        LOGGER.trace("After removing LIMIT: {}", conditionStr);
        conditionStr = conditionStr.replaceFirst(SubqueryConstants.LEADING_WHERE_PATTERN, "").trim();
        LOGGER.trace("After removing WHERE: {}", conditionStr);
        if (conditionStr.isEmpty()) {
            return new ArrayList<>();
        }
        LOGGER.trace("Extracted WHERE condition: {}", conditionStr);
        return parseConditions(conditionStr, ctx);
    }

    private record GroupByContext(String tableAndJoins, int groupByIndex, int orderByIndex,
                                  int limitIndex, ParseContext ctx,
                                  List<QueryParser.AggregateFunction> aggregates,
                                  Map<String, String> groupBySubQueries,
                                  List<String> groupBy,
                                  List<QueryParser.HavingCondition> havingConditions) {
    }

    private void processGroupByAndHaving(GroupByContext args) {
        String tableAndJoins = args.tableAndJoins();
        int groupByIndex = args.groupByIndex();
        ParseContext ctx = args.ctx();
        int groupByEndIndex = tableAndJoins.length();
        int[] clauseIndices = {args.orderByIndex(), args.limitIndex()};
        for (int idx : clauseIndices) {
            if (idx != -1 && idx > groupByIndex && idx < groupByEndIndex) {
                groupByEndIndex = idx;
            }
        }
        String groupByClause = tableAndJoins.substring(groupByIndex + 8, groupByEndIndex).trim();
        int havingIndex = findClauseOutsideSubquery(groupByClause, SqlKeywords.HAVING);
        String havingClause = null;
        if (havingIndex != -1) {
            havingClause = groupByClause.substring(havingIndex + 6).trim();
            groupByClause = groupByClause.substring(0, havingIndex).trim();
        }
        args.groupBy().addAll(parseGroupByClause(groupByClause, ctx.defaultTableName, ctx.database,
                ctx.combinedColumnTypes, ctx.tableAliases, args.groupBySubQueries()));
        if (havingClause != null) {
            args.havingConditions().addAll(parseHavingConditions(havingClause, ctx, args.aggregates()));
        }
    }

    private List<QueryParser.OrderByInfo> processOrderByClause(String tableAndJoins, int orderByIndex,
                                                                    int limitIndex, ParseContext ctx,
                                                                    List<QueryParser.SubQuery> subQueries) {
        int orderByEndIndex = limitIndex != -1 ? limitIndex : tableAndJoins.length();
        String orderByClause = tableAndJoins.substring(orderByIndex + 8, orderByEndIndex).trim();
        Pattern limitPattern = Pattern.compile("(?i)\\s*LIMIT\\s+\\d+(\\s+OFFSET\\s+\\d+)?\\s*$", Pattern.DOTALL);
        orderByClause = limitPattern.matcher(orderByClause).replaceAll("");
        return parseOrderByClause(orderByClause, ctx.defaultTableName, ctx.database, ctx.combinedColumnTypes,
                ctx.tableAliases, subQueries);
    }

    private Integer[] parseLimitOffset(String tableAndJoins, int limitIndex) {
        String afterLimit = tableAndJoins.substring(limitIndex + 5).trim();
        Pattern limitPattern = Pattern.compile("^\\s*(\\d+)\\s*(?:(?:\\s+OFFSET\\s+)|(?:\\s*;\\s*)?\\s*$)");
        Matcher limitMatcher = limitPattern.matcher(afterLimit);
        if (!limitMatcher.find()) {
            return new Integer[]{null, null};
        }
        Integer limit = Integer.parseInt(limitMatcher.group(1));
        Integer offset = null;
        String remaining = afterLimit.substring(limitMatcher.end()).trim();
        Pattern offsetPattern = Pattern.compile("(?i)^OFFSET\\s+(\\d+)\\s*(?:(?:\\s*;\\s*)?\\s*$)");
        Matcher offsetMatcher = offsetPattern.matcher(remaining);
        if (offsetMatcher.find()) {
            offset = Integer.parseInt(offsetMatcher.group(1));
        }
        return new Integer[]{limit, offset};
    }

    private QueryParser.AdditionalClauses parseAdditionalClauses(String tableAndJoins, ParseContext ctx,
                                                             List<QueryParser.AggregateFunction> aggregates,
                                                             List<QueryParser.SubQuery> subQueries) {
        List<QueryParser.Condition> conditions = new ArrayList<>();
        List<String> groupBy = new ArrayList<>();
        List<QueryParser.HavingCondition> havingConditions = new ArrayList<>();
        List<QueryParser.OrderByInfo> orderBy = new ArrayList<>();
        Integer limit = null;
        Integer offset = null;
        Map<String, String> groupBySubQueries = new HashMap<>();

        int whereIndex = findClauseOutsideSubquery(tableAndJoins, SqlKeywords.WHERE);
        int groupByIndex = findClauseOutsideSubquery(tableAndJoins, SqlKeywords.GROUP_BY);
        int orderByIndex = findClauseOutsideSubquery(tableAndJoins, SqlKeywords.ORDER_BY);
        int limitIndex = findClauseOutsideSubquery(tableAndJoins, SqlKeywords.LIMIT);

        if (whereIndex != -1) {
            conditions.addAll(processWhereClause(tableAndJoins, whereIndex, groupByIndex, orderByIndex, limitIndex, ctx));
        }

        if (groupByIndex != -1 && groupByIndex > whereIndex) {
            processGroupByAndHaving(new GroupByContext(tableAndJoins, groupByIndex, orderByIndex,
                    limitIndex, ctx, aggregates, groupBySubQueries, groupBy, havingConditions));
        }

        if (orderByIndex != -1 && orderByIndex > whereIndex && orderByIndex > groupByIndex) {
            orderBy.addAll(processOrderByClause(tableAndJoins, orderByIndex, limitIndex, ctx, subQueries));
        }

        if (limitIndex != -1 && limitIndex > whereIndex && limitIndex > groupByIndex && limitIndex > orderByIndex) {
            Integer[] limitOffset = parseLimitOffset(tableAndJoins, limitIndex);
            limit = limitOffset[0];
            offset = limitOffset[1];
        }

        return new QueryParser.AdditionalClauses(conditions, groupBy, havingConditions, orderBy, limit, offset, groupBySubQueries);
    }

    private int findClauseOutsideSubquery(String query, String clause) {
        Pattern quotedStringPattern = Pattern.compile("(?i)'[^'\\\\]*+(?:\\\\.[^'\\\\]*+)*+'");
        Pattern openParenPattern = Pattern.compile("\\(");
        Pattern closeParenPattern = Pattern.compile("\\)");
        Pattern clausePattern = Pattern.compile("(?i)\\b" + Pattern.quote(clause) + "\\b");
        Pattern wordPattern = Pattern.compile("[^\\s()']+");

        int parenDepth = 0;
        int clauseIndex = -1;
        int currentPos = 0;
        boolean inSubQuery = false;

        while (currentPos < query.length()) {
            TokenMatchResult match = matchClauseToken(query, currentPos, quotedStringPattern, openParenPattern,
                    closeParenPattern, clausePattern, wordPattern);

            if (match != null) {
                int newDepth = updateParenDepth(match, parenDepth);
                inSubQuery = updateSubQueryFlag(match, newDepth, inSubQuery, query);
                parenDepth = newDepth;

                if (parenDepth < 0) {
LOGGER.error("Несбалансированные скобки в запросе на позиции {}: {}",
                    match.start(), query);
                    return -1;
                }
                if (match.tokenType().equals(MessageConstants.TOKEN_CLAUSE) && parenDepth == 0 && !inSubQuery) {
LOGGER.trace("Considering clause {} at position {}, query: {}",
                    match.token(), match.start(), query);
                    clauseIndex = match.start();
                }
                currentPos = match.nextPos();
            } else {
                currentPos++;
            }
        }

        if (parenDepth != 0) {
            LOGGER.error("Несбалансированные скобки в запросе: parenDepth={}, query={}", parenDepth, query);
            return -1;
        }

        logClauseResult(clause, clauseIndex, query);
        return clauseIndex;
    }

    private record TokenMatchResult(String token, String tokenType, int nextPos, int start) {}

    private TokenMatchResult matchClauseToken(String query, int currentPos,
            Pattern quotedStringPattern, Pattern openParenPattern, Pattern closeParenPattern,
            Pattern clausePattern, Pattern wordPattern) {
        Matcher quotedStringMatcher = quotedStringPattern.matcher(query).region(currentPos, query.length());
        Matcher openParenMatcher = openParenPattern.matcher(query).region(currentPos, query.length());
        Matcher closeParenMatcher = closeParenPattern.matcher(query).region(currentPos, query.length());
        Matcher clauseMatcher = clausePattern.matcher(query).region(currentPos, query.length());
        Matcher wordMatcher = wordPattern.matcher(query).region(currentPos, query.length());

        if (quotedStringMatcher.lookingAt()) {
            return new TokenMatchResult(quotedStringMatcher.group(), ErrorMessages.TAG_QUOTED_STRING, quotedStringMatcher.end(), currentPos);
        }
        if (openParenMatcher.lookingAt()) {
            return new TokenMatchResult(openParenMatcher.group(), ErrorMessages.TAG_OPEN_PAREN, openParenMatcher.end(), currentPos);
        }
        if (closeParenMatcher.lookingAt()) {
            return new TokenMatchResult(closeParenMatcher.group(), ErrorMessages.TAG_CLOSE_PAREN, closeParenMatcher.end(), currentPos);
        }
        if (clauseMatcher.lookingAt()) {
            return new TokenMatchResult(clauseMatcher.group(), MessageConstants.TOKEN_CLAUSE, clauseMatcher.end(), currentPos);
        }
        if (wordMatcher.lookingAt()) {
            return new TokenMatchResult(wordMatcher.group(), "word", wordMatcher.end(), currentPos);
        }
        return null;
    }

    private int updateParenDepth(TokenMatchResult match, int currentDepth) {
        if (match.tokenType().equals(ErrorMessages.TAG_OPEN_PAREN)) {
            return currentDepth + 1;
        }
        if (match.tokenType().equals(ErrorMessages.TAG_CLOSE_PAREN)) {
            return currentDepth - 1;
        }
        return currentDepth;
    }

    private boolean updateSubQueryFlag(TokenMatchResult match, int parenDepth, boolean inSubQuery, String query) {
        if (match.tokenType().equals(ErrorMessages.TAG_OPEN_PAREN)
                && parenDepth == 1
                && match.start() + 7 < query.length()
                && query.substring(match.start(), match.start() + 7).toUpperCase().startsWith(ErrorMessages.SELECT_KEYWORD)) {
            return true;
        }
        if (match.tokenType().equals(ErrorMessages.TAG_CLOSE_PAREN) && parenDepth == 0 && inSubQuery) {
            return false;
        }
        return inSubQuery;
    }

    private void logClauseResult(String clause, int clauseIndex, String query) {
        if (clauseIndex == -1) {
            LOGGER.trace("Клауза {} не найдена вне подзапросов в запросе: {}", clause, query);
        } else {
            LOGGER.trace("Найдена клауза {} на индексе {} в запросе: {}", clause, clauseIndex, query);
        }
    }

    private static boolean isSubQueryExpression(String text) {
        String upper = text.toUpperCase();
        return upper.startsWith("(") && upper.contains(SqlKeywords.SELECT);
    }

    private List<QueryParser.OrderByInfo> parseOrderByClause(String orderByClause, String tableName, Database database,
                                                             Map<String, Class<?>> combinedColumnTypes,
                                                             Map<String, String> tableAliases,
                                                             List<QueryParser.SubQuery> subQueries) {
        List<QueryParser.OrderByInfo> orderBy = new ArrayList<>();
        List<String> items = splitCommaSeparatedItems(orderByClause);
        Pattern columnPattern = Pattern.compile(
                ErrorMessages.CASE_INSENSITIVE_START_PATTERN + QUALIFIED_IDENTIFIER_PATTERN + "|\\(\\s*+SELECT\\s++"
                        + SubqueryConstants.NESTED_EXPR_BODY + SubqueryConstants.NESTED_EXPR_CLOSE
                        + "\\))\\s*+(?:LIMIT\\s++\\d++(?:\\s++OFFSET\\s++\\d++)?)?\\s*+(ASC|DESC)?$",
                Pattern.DOTALL);

        for (String item : items) {
            orderBy.add(parseOrderByItem(item.trim(), tableName, database, combinedColumnTypes, tableAliases,
                    subQueries, columnPattern));
        }
        return orderBy;
    }

    private QueryParser.OrderByInfo parseOrderByItem(String item, String tableName, Database database,
                                                     Map<String, Class<?>> combinedColumnTypes,
                                                     Map<String, String> tableAliases,
                                                     List<QueryParser.SubQuery> subQueries,
                                                     Pattern columnPattern) {
        String[] stripped = stripOrderBySuffixes(item);
        String trimmedItem = stripped[0];
        Matcher columnMatcher = columnPattern.matcher(trimmedItem);
        if (!columnMatcher.matches()) {
            throw new IllegalArgumentException("Invalid ORDER BY item: " + trimmedItem);
        }
        String columnOrSubQuery = columnMatcher.group(1);
        String directionValue = stripped[1] != null ? stripped[1] : columnMatcher.group(2);
        boolean ascending = directionValue == null || directionValue.equalsIgnoreCase(SqlKeywords.ASC);

        if (isSubQueryExpression(columnOrSubQuery)) {
            String subQueryStr = columnOrSubQuery.substring(1, columnOrSubQuery.length() - 1).trim();
            validateSubQuery(subQueryStr);
            Query<?> subQuery = queryParser.parse(subQueryStr, database);
            subQueries.add(new QueryParser.SubQuery(subQuery, null));
            return new QueryParser.OrderByInfo(ErrorMessages.SUBQUERY_PREFIX + subQueries.size(), ascending);
        }
        columnOrSubQuery = unquoteQualifiedIdentifier(columnOrSubQuery);
        String normalizedColumn = normalizeColumnName(columnOrSubQuery, tableName, tableAliases);
        combinedColumnTypes.putIfAbsent(normalizedColumn, Object.class);
        validateColumn(normalizedColumn, combinedColumnTypes);
        return new QueryParser.OrderByInfo(normalizedColumn, ascending);
    }

    private static String[] stripOrderBySuffixes(String item) {
        String trimmedItem = item;
        String explicitDirection = null;
        Matcher limit = Pattern.compile("(?i)^(.*?)\\s+LIMIT\\s+\\d+(?:\\s+OFFSET\\s+\\d+)?\\s*$")
                .matcher(trimmedItem);
        if (limit.matches()) {
            trimmedItem = limit.group(1).trim();
        }
        Matcher direction = Pattern.compile("(?i)^(.*?)\\s+(ASC|DESC)\\s*$")
                .matcher(trimmedItem);
        if (direction.matches()) {
            trimmedItem = direction.group(1).trim();
            explicitDirection = direction.group(2);
        }
        return new String[]{trimmedItem, explicitDirection};
    }

    private List<String> parseGroupByClause(String groupByClause, String tableName, Database database,
                                            Map<String, Class<?>> combinedColumnTypes, Map<String, String> tableAliases,
                                            Map<String, String> groupBySubQueries) {
        List<String> groupBy = new ArrayList<>();
        List<String> items = splitCommaSeparatedItems(groupByClause);
        Pattern columnPattern = Pattern.compile(ErrorMessages.CASE_INSENSITIVE_START_PATTERN + QUALIFIED_IDENTIFIER_PATTERN + "|\\(\\s*+SELECT\\s++"
                + SubqueryConstants.NESTED_EXPR_BODY + SubqueryConstants.NESTED_EXPR_CLOSE + "\\))$", Pattern.DOTALL);

        for (String item : items) {
            String trimmedItem = item.trim();
            Matcher columnMatcher = columnPattern.matcher(trimmedItem);
            if (columnMatcher.matches()) {
                String columnOrSubQuery = columnMatcher.group(1);
                if (isSubQueryExpression(columnOrSubQuery)) {
                    String subQueryStr = columnOrSubQuery.substring(1, columnOrSubQuery.length() - 1).trim();
                    validateSubQuery(subQueryStr);
                    queryParser.parse(subQueryStr, database);
                    String marker = ErrorMessages.SUBQUERY_PREFIX + System.currentTimeMillis();
                    groupBy.add(marker);
                    if (groupBySubQueries != null) {
                        groupBySubQueries.put(marker, subQueryStr);
                    }
                } else {
                    columnOrSubQuery = unquoteQualifiedIdentifier(columnOrSubQuery);
                    String normalizedColumn = normalizeColumnName(columnOrSubQuery, tableName, tableAliases);
                    validateColumn(normalizedColumn, combinedColumnTypes);
                    groupBy.add(normalizedColumn);
                }
            } else {
                throw new IllegalArgumentException("Invalid GROUP BY item: " + trimmedItem);
            }
        }
        return groupBy;
    }

    private static final class CommaSplitState {
        int parenDepth;
        boolean inQuotes;
        boolean inQuotedIdentifier;
    }

    private List<String> splitCommaSeparatedItems(String input) {
        List<String> items = new ArrayList<>();
        StringBuilder currentItem = new StringBuilder();
        CommaSplitState state = new CommaSplitState();
        for (int i = 0; i < input.length(); i++) {
            appendCommaSeparatedChar(input.charAt(i), currentItem, items, state);
        }

        String lastItem = currentItem.toString().trim();
        if (!lastItem.isEmpty()) {
            items.add(lastItem);
        }
        return items;
    }

    private static void appendCommaSeparatedChar(char c, StringBuilder currentItem, List<String> items,
                                                 CommaSplitState state) {
        if (c == '\'') {
            state.inQuotes = !state.inQuotes;
            currentItem.append(c);
        } else if (c == '"' && !state.inQuotes) {
            state.inQuotedIdentifier = !state.inQuotedIdentifier;
            currentItem.append(c);
        } else if (state.inQuotes || state.inQuotedIdentifier) {
            currentItem.append(c);
        } else if (c == '(') {
            state.parenDepth++;
            currentItem.append(c);
        } else if (c == ')') {
            state.parenDepth--;
            currentItem.append(c);
        } else if (c == ',' && state.parenDepth == 0) {
            addCommaSeparatedItem(currentItem, items);
        } else {
            currentItem.append(c);
        }
    }

    private static void addCommaSeparatedItem(StringBuilder currentItem, List<String> items) {
        String item = currentItem.toString().trim();
        if (!item.isEmpty()) {
            items.add(item);
        }
        currentItem.setLength(0);
    }

    private List<QueryParser.Condition> parseConditions(String conditionStr, ParseContext ctx) {
        if (conditionStr == null || conditionStr.trim().isEmpty()) {
            return new ArrayList<>();
        }
        LOGGER.trace("Original conditionStr in parseConditions: {}", conditionStr);
        // Удаляем WHERE, если присутствует
        conditionStr = conditionStr.replaceFirst(SubqueryConstants.LEADING_WHERE_PATTERN, "").trim();
        LOGGER.trace("After removing WHERE in parseConditions: {}", conditionStr);
        // Очищаем строку от LIMIT
        Pattern limitPattern = Pattern.compile(SubqueryConstants.LIMIT_OFFSET_TAIL_PATTERN, Pattern.DOTALL);
        conditionStr = limitPattern.matcher(conditionStr).replaceAll("").trim();
        LOGGER.trace("After removing LIMIT in parseConditions: {}", conditionStr);
        if (conditionStr.isEmpty()) {
            return new ArrayList<>();
        }
        LOGGER.trace("Cleaned condition string: {}", conditionStr);
        try {
            List<Token> tokens = tokenizeConditions(conditionStr);
            return parseTokenizedConditions(tokens, ctx, null, false);
        } catch (IllegalArgumentException e) {
            LOGGER.error("Failed to tokenize condition: {}, Error: {}", conditionStr, e.getMessage());
            throw e;
        }
    }

    private static class Token {
        final TokenType type;
        final String value;

        Token(TokenType type, String value) {
            this.type = type;
            this.value = value;
        }

        enum TokenType {
            CONDITION, LOGICAL_OPERATOR, TABLE_ALIAS
        }
    }

    private List<Token> tokenizeConditions(String conditionStr) {
        LOGGER.trace("Starting tokenization of conditionStr: {}", conditionStr);
        String processedStr = conditionStr.replaceAll("(?i)(\\))\\s*(LIMIT\\s+\\d+)", "$1 $2");
        LOGGER.trace("After preprocessing for LIMIT: {}", processedStr);
        List<Map.Entry<String, Pattern>> patterns = buildTokenizationPatterns();

        List<Token> tokens = new ArrayList<>();
        int currentPos = 0;
        int stringLength = processedStr.length();

        while (currentPos < stringLength) {
            currentPos = skipWhitespace(processedStr, currentPos, stringLength);
            if (currentPos >= stringLength) {
                break;
            }

            TokenMatch match = findBestTokenMatch(processedStr, currentPos, stringLength, patterns);
            if (!match.matched) {
                tokens.add(new Token(Token.TokenType.CONDITION, processedStr.substring(currentPos).trim()));
                break;
            }

            Token.TokenType type = resolveTokenType(match.patternName);
            tokens.add(new Token(type, match.tokenValue));
            LOGGER.trace("Tokenized: {}, type: {}, position: {}",
                    new Object[]{match.tokenValue, type, currentPos});
            currentPos = match.endPos;
        }

        if (tokens.isEmpty()) {
            throw new IllegalArgumentException("No valid tokens found in condition: " + processedStr);
        }
        LOGGER.debug("Tokenization completed, tokens: {}", tokens);
        return tokens;
    }

    private record TokenMatch(boolean matched, String tokenValue, String patternName, int endPos) {}

    private int skipWhitespace(String str, int pos, int length) {
        while (pos < length && Character.isWhitespace(str.charAt(pos))) {
            pos++;
        }
        return pos;
    }

    private List<Map.Entry<String, Pattern>> buildTokenizationPatterns() {
        List<Map.Entry<String, Pattern>> patterns = new ArrayList<>();
        String quoted = SubqueryConstants.QUOTED_STRING_PATTERN;
        String nested = SubqueryConstants.NESTED_EXPR_BODY + SubqueryConstants.NESTED_EXPR_CLOSE;
        String optAlias = SubqueryConstants.OPTIONAL_GROUP_CLOSE;
        String ci = SubqueryConstants.CASE_INSENSITIVE;
        String wb = SubqueryConstants.WORD_BOUNDARY;
        patterns.add(Map.entry(SubqueryConstants.TOKEN_QUOTED_STRING, Pattern.compile(quoted)));
        patterns.add(Map.entry(SubqueryConstants.TOKEN_GROUPED_CONDITION, Pattern.compile("\\((?:[^()']++|" + quoted + ")*+\\)")));
        patterns.add(Map.entry(SubqueryConstants.TOKEN_IN_CONDITION,
                Pattern.compile(ErrorMessages.CASE_INSENSITIVE_GROUP_PATTERN + QUALIFIED_IDENTIFIER_PATTERN + ")\\s*+(NOT\\s*+)?IN\\s*+\\(\\s*+" + nested + "\\)(?:\\s++AS\\s++" + IDENTIFIER_PATTERN + optAlias)));
        patterns.add(Map.entry(SubqueryConstants.TOKEN_SUBQUERY_COMPARISON,
                Pattern.compile(ErrorMessages.CASE_INSENSITIVE_GROUP_PATTERN + QUALIFIED_IDENTIFIER_PATTERN + ")\\s*+(=|>|<|>=|<=|!=|<>)\\s*+\\(\\s*+SELECT\\b" + nested + "\\)\\s*+(?:AS\\s++" + IDENTIFIER_PATTERN + optAlias)));
        patterns.add(Map.entry(SubqueryConstants.TOKEN_SUBQUERY_LIKE,
                Pattern.compile(ErrorMessages.CASE_INSENSITIVE_GROUP_PATTERN + QUALIFIED_IDENTIFIER_PATTERN + ")\\s*+(NOT\\s++LIKE|LIKE)\\s*+\\(\\s*+SELECT\\b" + nested + "\\)\\s*+(?:AS\\s++" + IDENTIFIER_PATTERN + optAlias)));
        patterns.add(Map.entry(MessageConstants.TOKEN_LIKE_CONDITION,
                Pattern.compile(ErrorMessages.CASE_INSENSITIVE_GROUP_PATTERN + QUALIFIED_IDENTIFIER_PATTERN + ")\\s*(NOT\\s*)?LIKE\\s*" + quoted)));
        patterns.add(Map.entry(SubqueryConstants.TOKEN_NULL_CONDITION,
                Pattern.compile(ErrorMessages.CASE_INSENSITIVE_GROUP_PATTERN + QUALIFIED_IDENTIFIER_PATTERN + ")\\s*IS\\s*(NOT\\s+)?NULL" + wb)));
        patterns.add(Map.entry(SubqueryConstants.TOKEN_COMPARISON_CONDITION,
                Pattern.compile(ErrorMessages.CASE_INSENSITIVE_GROUP_PATTERN + QUALIFIED_IDENTIFIER_PATTERN + ")\\s*(=|>|<|>=|<=|!=|<>)\\s*(" + QUALIFIED_IDENTIFIER_PATTERN + "|'[^']*'|[-]?\\d+(?:\\.\\d*)?)")));
        patterns.add(Map.entry(SubqueryConstants.TOKEN_TABLE_ALIAS, Pattern.compile(ci + wb + SIMPLE_IDENTIFIER_PATTERN + "(?=\\s*\\." + SIMPLE_IDENTIFIER_PATTERN + wb + ")")));
        patterns.add(Map.entry(MessageConstants.TOKEN_LOGICAL_OPERATOR, Pattern.compile(ci + wb + "(AND|OR)" + wb)));
        patterns.add(Map.entry(SubqueryConstants.TOKEN_NOT_KEYWORD, Pattern.compile(ci + wb + "NOT" + wb)));
        patterns.add(Map.entry(SubqueryConstants.TOKEN_ALIAS, Pattern.compile(ci + wb + "AS\\s+" + IDENTIFIER_PATTERN + wb)));
        return patterns;
    }

    private TokenMatch findBestTokenMatch(String str, int pos, int length, List<Map.Entry<String, Pattern>> patterns) {
        for (Map.Entry<String, Pattern> entry : patterns) {
            Matcher matcher = entry.getValue().matcher(str).region(pos, length);
            if (matcher.lookingAt()) {
                String tokenValue = matcher.group().trim();
                if (!tokenValue.isEmpty()) {
                    LOGGER.trace("Applied pattern {}: Matched token='{}', End position={}, Remaining string='{}'",
                            new Object[]{entry.getKey(), tokenValue, matcher.end(), str.substring(matcher.end())});
                    return new TokenMatch(true, tokenValue, entry.getKey(), matcher.end());
                }
            } else {
                LOGGER.trace("Applied pattern {}: No match at position {}, Current string='{}'",
                        new Object[]{entry.getKey(), pos, str.substring(pos)});
            }
        }
        return new TokenMatch(false, null, null, length);
    }

    private Token.TokenType resolveTokenType(String patternName) {
        return switch (patternName) {
            case MessageConstants.TOKEN_LOGICAL_OPERATOR -> Token.TokenType.LOGICAL_OPERATOR;
            case SubqueryConstants.TOKEN_TABLE_ALIAS -> Token.TokenType.TABLE_ALIAS;
            default -> Token.TokenType.CONDITION;
        };
    }
    private List<QueryParser.Condition> parseTokenizedConditions(List<Token> tokens, ParseContext ctx,
                                                             String conjunction, boolean not) {
        List<QueryParser.Condition> conditions = new ArrayList<>();
        String currentConjunction = conjunction;
        String lastAlias = null;

        for (int i = 0; i < tokens.size(); i++) {
            Token token = tokens.get(i);
            LOGGER.debug("Processing token: {0}, type: {1}", token.value, token.type);

            if (token.type == Token.TokenType.LOGICAL_OPERATOR) {
                currentConjunction = token.value.toUpperCase();
                LOGGER.debug("Set conjunction: {0}", currentConjunction);
            } else if (token.type == Token.TokenType.TABLE_ALIAS) {
                lastAlias = token.value;
                LOGGER.debug("Captured table alias: {0}", lastAlias);
            } else if (token.value.equalsIgnoreCase(SqlKeywords.NOT)) {
                not = true;
                LOGGER.trace("Processing NOT keyword, negation enabled for next condition");
            } else {
                String condStr = token.value;
                String effectiveTableName = lastAlias != null ? ctx.tableAliases.getOrDefault(lastAlias, lastAlias) : ctx.defaultTableName;
                QueryParser.Condition condition = parseConditionByType(condStr, ctx, effectiveTableName, currentConjunction, not);
                conditions.add(condition);
                lastAlias = null;
                currentConjunction = null;
                not = false;
            }
        }

        LOGGER.debug("Parsed conditions: {0}", conditions);
        return conditions;
    }

    private QueryParser.Condition parseConditionByType(String condStr, ParseContext ctx,
                                                      String effectiveTableName, String conjunction, boolean not) {
        if (condStr.startsWith("(") && condStr.endsWith(")")) {
            return parseGroupedCondition(condStr, ctx, effectiveTableName, conjunction, not);
        }
        Pattern scalarSubQuery = Pattern.compile(
                "(?is)^\\s*[A-Z_][A-Z0-9_.]*\\s*(<>|!=|>=|<=|=|>|<)\\s*\\(\\s*SELECT\\b.*");
        if (scalarSubQuery.matcher(condStr).matches()) {
            return parseSubQueryCondition(condStr, withDefaultTableName(ctx, effectiveTableName), conjunction, not);
        }
        if (condStr.toUpperCase().contains(MessageConstants.SQL_IN_SPACED)) {
            return parseInCondition(condStr, withDefaultTableName(ctx, effectiveTableName), conjunction);
        }
        if (condStr.toUpperCase().contains(SqlKeywords.SELECT)) {
            LOGGER.debug("Attempting to parse subquery condition: {0}", condStr);
            return parseSubQueryCondition(condStr, withDefaultTableName(ctx, effectiveTableName), conjunction, not);
        }
        LOGGER.debug("Parsing single condition: {0}", condStr);
        return parseSingleCondition(condStr, withDefaultTableName(ctx, effectiveTableName), conjunction, not);
    }

    private QueryParser.Condition parseGroupedCondition(String condStr, ParseContext ctx,
                                                       String effectiveTableName, String conjunction, boolean not) {
        String subCondStr = condStr.substring(1, condStr.length() - 1).trim();
        if (subCondStr.toUpperCase().startsWith(SqlKeywords.SELECT)) {
            validateSubQuery(subCondStr);
            Query<?> subQuery = queryParser.parse(subCondStr, ctx.database);
            String columnName = effectiveTableName + ".unknown";
            return new QueryParser.Condition(columnName, new QueryParser.SubQuery(subQuery, null), conjunction, not);
        }
        List<Token> subTokens = tokenizeConditions(subCondStr);
        List<QueryParser.Condition> subConditions = parseTokenizedConditions(subTokens,
                withDefaultTableName(ctx, effectiveTableName), conjunction, not);
        return new QueryParser.Condition(subConditions, conjunction, not);
    }

    private ParseContext withDefaultTableName(ParseContext ctx, String defaultTableName) {
        if (ctx.defaultTableName.equals(defaultTableName)) {
            return ctx;
        }
        return new ParseContext(defaultTableName, ctx.database, ctx.originalQuery, ctx.isJoinCondition,
                ctx.combinedColumnTypes, ctx.tableAliases, ctx.columnAliases);
    }

    // Модифицируем метод parseInCondition
// Удаляем createCustomSubQuery, так как он несовместим с Query<T>
// Вместо этого модифицируем parseInCondition для хранения подзапроса как строки

    private QueryParser.Condition parseInCondition(String condStr, ParseContext ctx, String conjunction) {
        Pattern inPattern = Pattern.compile(
                ErrorMessages.CASE_INSENSITIVE_START_PATTERN + QUALIFIED_IDENTIFIER_PATTERN + ")\\s++(NOT\\s++)?IN\\s*+\\(\\s*+(SELECT"
                        + SubqueryConstants.NESTED_EXPR_BODY + SubqueryConstants.NESTED_EXPR_CLOSE
                        + ")\\)\\s*+(?:AS\\s++" + IDENTIFIER_PATTERN + SubqueryConstants.OPTIONAL_GROUP_CLOSE
                        + "(?:\\s++LIMIT\\s++\\d++(?:\\s++OFFSET\\s++\\d++)?)?$",
                Pattern.DOTALL);
        Matcher inMatcher = inPattern.matcher(condStr);
        if (!inMatcher.matches()) {
            return parseInValuesCondition(condStr, ctx, conjunction);
        }
        return parseInSubQueryCondition(inMatcher, ctx, conjunction);
    }

    private QueryParser.Condition parseInValuesCondition(String condStr, ParseContext ctx, String conjunction) {
        Pattern valuesInPattern = Pattern.compile(
                ErrorMessages.CASE_INSENSITIVE_START_PATTERN + QUALIFIED_IDENTIFIER_PATTERN + ")\\s+(NOT\\s+)?IN\\s*\\(([^)]*+)\\)$",
                Pattern.DOTALL);
        Matcher valuesMatcher = valuesInPattern.matcher(condStr);
        if (!valuesMatcher.matches()) {
            throw new IllegalArgumentException("Invalid IN condition format: " + condStr);
        }

        String column = unquoteQualifiedIdentifier(valuesMatcher.group(1).trim());
        boolean inNot = valuesMatcher.group(2) != null;
        String valuesStr = valuesMatcher.group(3).trim();
        String normalizedColumn = normalizeColumnName(column, ctx.defaultTableName, ctx.tableAliases);
        Class<?> columnType = getColumnType(normalizedColumn, ctx.combinedColumnTypes);

        LOGGER.debug("Parsing IN condition: column={0}, values={1}, not={2}", normalizedColumn, valuesStr, inNot);

        List<String> valueParts = splitInValues(valuesStr);
        List<Object> inValues = parseInValues(valueParts, normalizedColumn, columnType);
        if (inValues.isEmpty()) {
            throw new IllegalArgumentException("Empty IN list in: " + condStr);
        }
        LOGGER.debug("Parsed IN values condition: {0} {1}IN {2}", normalizedColumn, inNot ? "NOT " : "", inValues);
        return new QueryParser.Condition(normalizedColumn, inValues, conjunction, inNot);
    }

     private List<Object> parseInValues(List<String> valueParts, String normalizedColumn, Class<?> columnType) {
         return valueParts.stream()
                 .map(String::trim)
                 .filter(val -> !val.isEmpty())
                 .map(val -> parseConditionValue(normalizedColumn, val, columnType))
                 .collect(Collectors.toList());
     }

    private QueryParser.Condition parseInSubQueryCondition(Matcher inMatcher, ParseContext ctx, String conjunction) {
        String column = unquoteQualifiedIdentifier(inMatcher.group(1).trim());
        boolean inNot = inMatcher.group(2) != null;
        String subQueryStr = inMatcher.group(3).trim();
        String normalizedColumn = normalizeColumnName(column, ctx.defaultTableName, ctx.tableAliases);

        LOGGER.debug("Parsing IN subquery condition: column={0}, subquery={1}, not={2}", normalizedColumn, subQueryStr, inNot);

        validateSubQuery(subQueryStr);
        Query<?> subQuery = createSubQueryHolder(subQueryStr);
        QueryParser.SubQuery subQueryObj = new QueryParser.SubQuery(subQuery, null);
        LOGGER.debug("Parsed IN subquery condition: {0} {1}IN (subquery: {2})", normalizedColumn, inNot ? "NOT " : "", subQueryStr);
        return new QueryParser.Condition(normalizedColumn, subQueryObj, conjunction, inNot);
    }

    private Query<Object> createSubQueryHolder(String subQueryStr) {
        return new Query<>() {
            @Override
            @SuppressWarnings("unused")
            public Object execute(Table table) {
                throw new UnsupportedOperationException("Subquery execution should be handled by SelectQuery: " + subQueryStr);
            }
            @Override
            public String toString() {
                return subQueryStr;
            }
        };
    }

    private List<String> splitInValues(String input) {
        List<String> values = new ArrayList<>();
        StringBuilder current = new StringBuilder();
        boolean inQuotes = false;
        int parenDepth = 0;

        for (int i = 0; i < input.length(); i++) {
             char c = input.charAt(i);
             if (c == '\'') {
                 inQuotes = !inQuotes;
                 current.append(c);
             } else if (!inQuotes) {
                 if (c == '(') {
                     parenDepth++;
                     current.append(c);
                 } else if (c == ')') {
                     parenDepth--;
                     current.append(c);
                 } else if (c == ',' && parenDepth == 0) {
                     addInValue(current, values);
                 } else {
                     current.append(c);
                 }
             } else {
                 current.append(c);
             }
         }

        String value = current.toString().trim();
        if (!value.isEmpty()) {
            values.add(value);
        }
        return values;
    }

    private static void addInValue(StringBuilder current, List<String> values) {
        String val = current.toString().trim();
        if (!val.isEmpty()) {
            values.add(val);
        }
        current.setLength(0);
    }

    private QueryParser.Condition parseSubQueryCondition(String condStr, ParseContext ctx, String conjunction, boolean not) {
        String withoutTrailingAlias = condStr.replaceAll(
                "(?is)\\s+AS\\s+[A-Z_][A-Z0-9_$]*\\s*$", "").trim();
        Pattern subQueryPattern = Pattern.compile(
                "(?is)^(.+?)\\s*(<>|!=|>=|<=|=|>|<|\\bLIKE\\b|NOT\\s+LIKE)\\s*\\(\\s*(SELECT\\b.*)\\)\\s*$",
                Pattern.DOTALL);
        Matcher subQueryMatcher = subQueryPattern.matcher(withoutTrailingAlias);
        if (!subQueryMatcher.matches()) {
            throw new IllegalArgumentException("Invalid subquery condition format: " + condStr);
        }

        String column = unquoteQualifiedIdentifier(subQueryMatcher.group(1).trim());
        String operatorStr = subQueryMatcher.group(2).trim();
        String subQueryContent = subQueryMatcher.group(3).trim();

        String subQueryStr = extractSubQueryString(subQueryContent);
        validateSubQuery(subQueryStr);
        Query<?> subQuery = createSubQueryHolder(subQueryStr);
        QueryParser.SubQuery newSubQuery = new QueryParser.SubQuery(subQuery, null);
        QueryParser.Operator operator = parseOperator(operatorStr);
        String normalizedColumn = normalizeColumnName(column, ctx.defaultTableName, ctx.tableAliases);
        validateColumn(normalizedColumn, ctx.combinedColumnTypes);
        LOGGER.debug("Parsed subquery condition: {0} {1} (subquery: {2})", normalizedColumn, operatorStr, subQueryStr);
        return new QueryParser.Condition(normalizedColumn, newSubQuery, operator, conjunction, not);
    }

    private String extractSubQueryString(String subQueryContent) {
        int endIndex = findMatchingClosingParen(subQueryContent);
        if (endIndex == -1) {
            return subQueryContent.trim();
        }
        return subQueryContent.substring(0, endIndex).trim();
    }

    private int findMatchingClosingParen(String subQueryContent) {
        int parenDepth = 1;
        boolean inQuotes = false;
        for (int i = 0; i < subQueryContent.length(); i++) {
            char c = subQueryContent.charAt(i);
            if (c == '\'') {
                inQuotes = !inQuotes;
            } else if (!inQuotes) {
                if (c == '(') {
                    parenDepth++;
                } else if (c == ')') {
                    parenDepth--;
                    if (parenDepth == 0) {
                        return i;
                    }
                }
            }
        }
        return -1;
    }

    private void validateSubQuery(String subQueryStr) {
        if (!subQueryStr.toUpperCase().startsWith(SqlKeywords.SELECT)) {
            throw new IllegalArgumentException("Invalid subquery: must start with SELECT: " + subQueryStr);
        }
        if (!subQueryStr.toUpperCase().contains(MessageConstants.SQL_FROM_SPACED)) {
            throw new IllegalArgumentException("Invalid subquery: missing FROM clause: " + subQueryStr);
        }
        int[] parenDepth = {0};
         boolean[] inQuotes = {false};
         IntStream.range(0, subQueryStr.length()).forEach(i -> {
             char c = subQueryStr.charAt(i);
             if (c == '\'') {
                 inQuotes[0] = !inQuotes[0];
             } else if (!inQuotes[0]) {
                 if (c == '(') {
                     parenDepth[0]++;
                 } else if (c == ')') {
                     parenDepth[0]--;
                     if (parenDepth[0] < 0) {
                         throw new IllegalArgumentException(ErrorMessages.UNBALANCED_PARENS_SUBQUERY + subQueryStr);
                     }
                 }
             }
         });
        if (parenDepth[0] != 0) {
            throw new IllegalArgumentException(ErrorMessages.UNBALANCED_PARENS_SUBQUERY + subQueryStr);
        }
    }

    private QueryParser.Condition parseSingleCondition(String condStr, ParseContext ctx,
                                                    String conjunction, boolean not) {
        LOGGER.debug("Parsing single condition: {0}, full condition={1}", condStr, condStr);
        condStr = condStr.replaceAll("(<>|!=|>=|<=|=|>|<)", " $1 ").replaceAll(SubqueryConstants.WHITESPACE_PATTERN, SubqueryConstants.SINGLE_SPACE).trim();
        LOGGER.debug("Normalized condition: {0}", condStr);

        QueryParser.Condition likeResult = parseLikeCondition(condStr, ctx, conjunction, not);
        if (likeResult != null) {
            return likeResult;
        }

        QueryParser.Condition isNullResult = parseIsNullCondition(condStr, ctx, conjunction, not);
        if (isNullResult != null) {
            return isNullResult;
        }

        return parseComparisonCondition(condStr, ctx, conjunction, not);
    }

    private QueryParser.Condition parseLikeCondition(String condStr, ParseContext ctx,
                                                    String conjunction, boolean not) {
        Pattern likePattern = Pattern.compile(ErrorMessages.CASE_INSENSITIVE_START_PATTERN + QUALIFIED_IDENTIFIER_PATTERN + ")\\s*(LIKE|NOT\\s+LIKE)\\s*('(?:''|[^'])*+')");
        Matcher likeMatcher = likePattern.matcher(condStr);
        if (!likeMatcher.matches()) {
            return null;
        }
        String column = unquoteQualifiedIdentifier(likeMatcher.group(1).trim());
        String operatorStr = likeMatcher.group(2).toUpperCase();
        String value = likeMatcher.group(3).substring(1, likeMatcher.group(3).length() - 1);
        String normalizedColumn = normalizeColumnName(column, ctx.defaultTableName, ctx.tableAliases);
        validateColumn(normalizedColumn, ctx.combinedColumnTypes);
        QueryParser.Operator operator = operatorStr.equals(SqlKeywords.LIKE) ? QueryParser.Operator.LIKE : QueryParser.Operator.NOT_LIKE;
        Object parsedValue = parseConditionValue(normalizedColumn, "'" + value + "'", getColumnType(normalizedColumn, ctx.combinedColumnTypes));
        return new QueryParser.Condition(normalizedColumn, parsedValue, operator, conjunction, not);
    }

    private QueryParser.Condition parseIsNullCondition(String condStr, ParseContext ctx,
                                                      String conjunction, boolean not) {
        Pattern isNullPattern = Pattern.compile(ErrorMessages.CASE_INSENSITIVE_START_PATTERN + QUALIFIED_IDENTIFIER_PATTERN + ")\\s+IS\\s+(NOT\\s+)?NULL\\b");
        Matcher isNullMatcher = isNullPattern.matcher(condStr);
        if (!isNullMatcher.matches()) {
            return null;
        }
        String column = unquoteQualifiedIdentifier(isNullMatcher.group(1).trim());
        boolean isNotNull = isNullMatcher.group(2) != null;
        String normalizedColumn = normalizeColumnName(column, ctx.defaultTableName, ctx.tableAliases);
        validateColumn(normalizedColumn, ctx.combinedColumnTypes);
        QueryParser.Operator operator = isNotNull ? QueryParser.Operator.IS_NOT_NULL : QueryParser.Operator.IS_NULL;
        return new QueryParser.Condition(normalizedColumn, operator, conjunction, not);
    }

    private QueryParser.Condition parseComparisonCondition(String condStr, ParseContext ctx,
                                                          String conjunction, boolean not) {
        String[] operators = {"!=", "<>", ">=", "<=", "=", "<", ">"};
        QueryParser.OperatorInfo operatorInfo = findOperator(condStr, operators);
        if (operatorInfo == null) {
            throw new IllegalArgumentException("Invalid condition: no valid operator found in '" + condStr + "'");
        }

        String leftPart = condStr.substring(0, operatorInfo.index).trim();
        String rightPart = condStr.substring(operatorInfo.endIndex).trim();
        String column = unquoteQualifiedIdentifier(leftPart);
        String normalizedColumn = normalizeColumnName(column, ctx.defaultTableName, ctx.tableAliases);
        validateColumn(normalizedColumn, ctx.combinedColumnTypes);

        RightPartResult rightResult = parseRightOperand(rightPart, normalizedColumn, ctx);
        QueryParser.Operator operator = parseOperator(operatorInfo.operator);

        if (ctx.isJoinCondition && !rightColumnIsFromDifferentTable(normalizedColumn, rightResult.rightColumn)) {
            throw new IllegalArgumentException("Join condition must compare columns from different tables: " + condStr);
        }

        return buildComparisonCondition(normalizedColumn, rightResult, operator, conjunction, not, ctx);
    }

    private record RightPartResult(String rightColumn, Object value) {}

    private RightPartResult parseRightOperand(String rightPart, String normalizedColumn, ParseContext ctx) {
        Pattern columnPattern = Pattern.compile("(?i)^" + QUALIFIED_IDENTIFIER_PATTERN + "$");
        String upperRightPart = rightPart.toUpperCase();

        if (upperRightPart.equals(SqlKeywords.NULL)) {
            return new RightPartResult(null, null);
        }
        if (upperRightPart.equals(SqlKeywords.TRUE) || upperRightPart.equals(SqlKeywords.FALSE)) {
            return parseBooleanOperand(rightPart, normalizedColumn, ctx);
        }
        if (columnPattern.matcher(rightPart).matches()) {
            return new RightPartResult(unquoteQualifiedIdentifier(rightPart), null);
        }
        Object value = parseConditionValue(normalizedColumn, rightPart, getColumnType(normalizedColumn, ctx.combinedColumnTypes));
        return new RightPartResult(null, value);
    }

    private RightPartResult parseBooleanOperand(String rightPart, String normalizedColumn, ParseContext ctx) {
        Class<?> literalColumnType = getColumnType(normalizedColumn, ctx.combinedColumnTypes);
        if (literalColumnType != Boolean.class) {
            throw new IllegalArgumentException(MessageConstants.ERROR_BOOLEAN_VALUE_PREFIX + rightPart + "' does not match column type: " + literalColumnType.getSimpleName());
        }
        return new RightPartResult(null, Boolean.parseBoolean(rightPart));
    }

    private QueryParser.Condition buildComparisonCondition(String normalizedColumn, RightPartResult rightResult,
                                                          QueryParser.Operator operator, String conjunction,
                                                          boolean not, ParseContext ctx) {
        if (rightResult.rightColumn() != null) {
            String normalizedRightColumn = normalizeColumnName(rightResult.rightColumn(), ctx.defaultTableName, ctx.tableAliases);
            validateColumn(normalizedRightColumn, ctx.combinedColumnTypes);
            return new QueryParser.Condition(normalizedColumn, normalizedRightColumn, operator, conjunction, not);
        }
        return new QueryParser.Condition(normalizedColumn, rightResult.value(), operator, conjunction, not);
    }

    private QueryParser.Operator parseOperator(String operatorStr) {
        return SqlParsingUtils.parseOperator(operatorStr);
    }

    private QueryParser.OperatorInfo findOperator(String condStr, String[] operators) {
        int parenDepth = 0;
        boolean inQuotes = false;
        for (int i = 0; i < condStr.length(); i++) {
            char c = condStr.charAt(i);
            if (c == '\'') {
                inQuotes = !inQuotes;
                continue;
            }
            if (inQuotes) {
                continue;
            }
            if (c == '(') {
                parenDepth++;
            } else if (c == ')') {
                parenDepth--;
            } else if (parenDepth == 0) {
                QueryParser.OperatorInfo match = matchOperatorAt(condStr, i, operators);
                if (match != null) {
                    return match;
                }
            }
        }
        return null;
    }

    private QueryParser.OperatorInfo matchOperatorAt(String condStr, int index, String[] operators) {
        for (String op : operators) {
            Pattern opPattern = Pattern.compile("(?i)" + Pattern.quote(op));
            Matcher opMatcher = opPattern.matcher(condStr);
            if (opMatcher.find(index) && opMatcher.start() == index) {
                return new QueryParser.OperatorInfo(opMatcher.group(), opMatcher.start(), opMatcher.end());
            }
        }
        return null;
    }

    private boolean rightColumnIsFromDifferentTable(String leftColumn, String rightColumn) {
        if (rightColumn == null) {
            return true;
        }
        String leftPrefix = leftColumn.contains(".") ? leftColumn.split(SubqueryConstants.DOT_SEPARATOR)[0] : null;
        String rightPrefix = rightColumn.contains(".") ? rightColumn.split(SubqueryConstants.DOT_SEPARATOR)[0] : null;
        if (leftPrefix == null || rightPrefix == null) {
            return true;
        }
        return !leftPrefix.equalsIgnoreCase(rightPrefix);
    }

    private Object parseConditionValue(String column, String value, Class<?> columnType) {
        return resolver.parseConditionValue(column, value, columnType);
    }

    private Class<?> getColumnType(String column, Map<String, Class<?>> combinedColumnTypes) {
        if (column != null && column.toUpperCase(java.util.Locale.ROOT).contains("__SQL_TPC_")) {
            String upper = column.toUpperCase(java.util.Locale.ROOT);
            for (String key : diesel.expression.sql.CanonicalSqlRewriter.markerKeys()) {
                if (upper.endsWith(key.toUpperCase(java.util.Locale.ROOT))) {
                    return diesel.expression.sql.CanonicalSqlRewriter.markerTypeByKey(key);
                }
            }
            return Object.class;
        }
        Class<?> type = SqlParsingUtils.resolveColumnType(column, combinedColumnTypes);
        if (type != null) {
            return type;
        }
        throw new IllegalArgumentException(ErrorMessages.UNKNOWN_COLUMN_PREFIX + column);
    }

    private void validateColumn(String column, Map<String, Class<?>> combinedColumnTypes) {
        if (column != null && column.toUpperCase(java.util.Locale.ROOT).contains("__SQL_TPC_")) {
            return;
        }
        SqlParsingUtils.validateColumn(column, combinedColumnTypes);
    }

    private String normalizeColumnName(String column, String defaultTableName, Map<String, String> tableAliases) {
        return SqlParsingUtils.normalizeColumnName(column, defaultTableName, tableAliases);
    }

    private List<QueryParser.HavingCondition> parseHavingConditions(String havingClause, ParseContext ctx,
                                                                List<QueryParser.AggregateFunction> aggregates) {
        List<QueryParser.HavingCondition> conditions = new ArrayList<>();
        HavingParseState state = new HavingParseState();

        int i = 0;
        while (i < havingClause.length()) {
            int nextI = processHavingChar(i, havingClause, state, conditions, ctx, aggregates);
            if (shouldBreakHavingProcessing(nextI)) {
                break;
            }
            i = nextI + 1;
        }

        appendFinalCondition(state, conditions, ctx, aggregates);
        return conditions;
    }

    private static final int AND_OR_BREAK_SENTINEL = -1;

    private int processHavingChar(int i, String havingClause, HavingParseState state,
                                  List<QueryParser.HavingCondition> conditions, ParseContext ctx,
                                  List<QueryParser.AggregateFunction> aggregates) {
        char c = havingClause.charAt(i);
        if (c == '\'') {
            state.inQuotes = !state.inQuotes;
            state.currentCondition.append(c);
            return i;
        }
        if (state.inQuotes) {
            state.currentCondition.append(c);
            return i;
        }
        if (c == '(') {
            handleOpenParen(c, state);
            return i;
        }
        if (c == ')') {
            handleCloseParen(state, conditions, ctx, aggregates);
            return i;
        }
        if (state.parenDepth == 0 && c == ' ') {
            int newI = handleSpaceSeparator(i, havingClause, state, conditions, ctx, aggregates);
            if (newI != i && !shouldBreakHavingProcessing(newI)) {
                return newI;
            }
        }
        state.currentCondition.append(c);
        return i;
    }

    private void handleOpenParen(char c, HavingParseState state) {
        state.parenDepth++;
        state.currentCondition.append(c);
    }

    private void handleCloseParen(HavingParseState state, List<QueryParser.HavingCondition> conditions,
                                  ParseContext ctx, List<QueryParser.AggregateFunction> aggregates) {
        state.parenDepth--;
        state.currentCondition.append(')');
        if (state.parenDepth == 0 && state.currentCondition.length() > 0) {
            String condStr = state.currentCondition.toString().trim();
            if (condStr.startsWith("(") && condStr.endsWith(")")) {
                condStr = condStr.substring(1, condStr.length() - 1).trim();
                if (!condStr.isEmpty()) {
                    List<QueryParser.HavingCondition> subConditions = parseHavingConditions(condStr, ctx, aggregates);
                    conditions.add(new QueryParser.HavingCondition(subConditions, state.conjunction, state.not));
                }
                resetState(state);
            }
        }
    }

    private int handleSpaceSeparator(int i, String havingClause, HavingParseState state,
                                     List<QueryParser.HavingCondition> conditions, ParseContext ctx,
                                     List<QueryParser.AggregateFunction> aggregates) {
        String nextToken = getNextToken(havingClause, i + 1);
        if (nextToken.equalsIgnoreCase(SqlKeywords.AND) || nextToken.equalsIgnoreCase(SqlKeywords.OR)) {
            String condStr = state.currentCondition.toString().trim();
            if (!condStr.isEmpty()) {
                QueryParser.HavingCondition condition = parseSingleHavingCondition(condStr, ctx, aggregates, state.conjunction, state.not);
                conditions.add(condition);
                state.conjunction = nextToken.toUpperCase();
                state.not = false;
                state.currentCondition = new StringBuilder();
                return i + nextToken.length();
            }
        } else if (nextToken.equalsIgnoreCase(SqlKeywords.NOT)) {
            state.not = true;
            state.currentCondition.append(' ');
            return i + nextToken.length();
        }
        return i;
    }

    private boolean shouldBreakHavingProcessing(int result) {
        return result == AND_OR_BREAK_SENTINEL;
    }

    private void appendFinalCondition(HavingParseState state, List<QueryParser.HavingCondition> conditions,
                                      ParseContext ctx, List<QueryParser.AggregateFunction> aggregates) {
        String finalCondStr = state.currentCondition.toString().trim();
        if (!finalCondStr.isEmpty()) {
            QueryParser.HavingCondition condition = parseSingleHavingCondition(finalCondStr, ctx, aggregates, state.conjunction, state.not);
            conditions.add(condition);
        }
    }

    private void resetState(HavingParseState state) {
        state.currentCondition = new StringBuilder();
        state.conjunction = null;
        state.not = false;
    }

    private static final class HavingParseState {
        StringBuilder currentCondition = new StringBuilder();
        boolean inQuotes;
        int parenDepth;
        String conjunction;
        boolean not;
    }

    private QueryParser.OperatorInfo findHavingOperator(String condStr) {
        String[] operators = {"=", "!=", "<>", ">=", "<=", "<", ">"};
        int parenDepth = 0;
        boolean inQuotes = false;
        for (int i = 0; i < condStr.length(); i++) {
            char ch = condStr.charAt(i);
            if (ch == '\'') {
                inQuotes = !inQuotes;
                continue;
            }
            if (inQuotes) {
                continue;
            }
            if (ch == '(') {
                parenDepth++;
            } else if (ch == ')') {
                parenDepth--;
            } else if (parenDepth == 0) {
                QueryParser.OperatorInfo match = findHavingOperatorAt(condStr, i, operators);
                if (match != null) {
                    return match;
                }
            }
        }
        return null;
    }

    private QueryParser.OperatorInfo findHavingOperatorAt(String condStr, int index, String[] operators) {
        for (String op : operators) {
            if (condStr.regionMatches(true, index, op, 0, op.length())) {
                char prevChar = index > 0 ? condStr.charAt(index - 1) : ' ';
                char nextChar = index + op.length() < condStr.length() ? condStr.charAt(index + op.length()) : ' ';
                if (Character.isWhitespace(prevChar) && Character.isWhitespace(nextChar)) {
                    return new QueryParser.OperatorInfo(op, index, index + op.length());
                }
            }
        }
        return null;
    }

    private QueryParser.AggregateFunction resolveAggregate(String leftPart, ParseContext ctx,
                                                           List<QueryParser.AggregateFunction> aggregates) {
        for (QueryParser.AggregateFunction agg : aggregates) {
            String aggStr = agg.toString();
            String aggBase = agg.alias != null
                    ? aggStr.replaceFirst("(?i)\\s+AS\\s+" + Pattern.quote(agg.alias) + "$", "")
                    : aggStr;
            if (aggBase.equalsIgnoreCase(leftPart) || (agg.alias != null && agg.alias.equalsIgnoreCase(leftPart))) {
                return agg;
            }
        }

        Pattern aggPattern = Pattern.compile("(?i)^(COUNT|MIN|MAX|AVG|SUM)\\s*+\\(\\s*+(" + QUALIFIED_IDENTIFIER_PATTERN + "|\\*|\\(\\s*+SELECT\\s++"
                + SubqueryConstants.NESTED_EXPR_BODY + SubqueryConstants.NESTED_EXPR_CLOSE
                + "))\\s*+\\)(?:\\s++AS\\s++(" + IDENTIFIER_PATTERN + "))?$", Pattern.DOTALL);
        Matcher aggMatcher = aggPattern.matcher(leftPart);
        if (!aggMatcher.matches()) {
            throw new IllegalArgumentException("Invalid HAVING condition: left side must be an aggregate function: " + leftPart);
        }
        String funcName = aggMatcher.group(1);
        String columnOrSubQuery = aggMatcher.group(2);
        String alias = unquoteIdentifier(aggMatcher.group(3));
        if (isSubQueryExpression(columnOrSubQuery)) {
            String subQueryStr = columnOrSubQuery.substring(1, columnOrSubQuery.length() - 1).trim();
            validateSubQuery(subQueryStr);
            Query<?> subQuery = queryParser.parse(subQueryStr, ctx.database);
            return new QueryParser.AggregateFunction(funcName, new QueryParser.SubQuery(subQuery, null), alias);
        }
        columnOrSubQuery = unquoteQualifiedIdentifier(columnOrSubQuery);
        String normalizedColumn = normalizeColumnName(columnOrSubQuery, ctx.defaultTableName, ctx.tableAliases);
        validateColumn(normalizedColumn, ctx.combinedColumnTypes);
        return new QueryParser.AggregateFunction(funcName, columnOrSubQuery, alias);
    }

    private Object resolveHavingValue(String rightPart, QueryParser.AggregateFunction aggregate, ParseContext ctx) {
        if (!isSubQueryExpression(rightPart)) {
            Class<?> valueType;
            if (aggregate.functionName.equals(SqlKeywords.COUNT)) {
                valueType = Long.class;
            } else if (aggregate.column != null) {
                valueType = getColumnType(aggregate.column, ctx.combinedColumnTypes);
            } else {
                valueType = Double.class;
            }
            return parseConditionValue(aggregate.toString(), rightPart, valueType);
        }
        return resolveHavingSubQueryValue(rightPart, ctx);
    }

    private Object resolveHavingSubQueryValue(String rightPart, ParseContext ctx) {
        String cleanRightPart = rightPart.replaceFirst("(?i)\\s+AS\\s+" + IDENTIFIER_PATTERN + "\\s*$", "").trim();
        if (!(cleanRightPart.startsWith("(") && cleanRightPart.endsWith(")"))) {
            throw new IllegalArgumentException("Invalid HAVING subquery on right side: " + rightPart);
        }
        String subQueryStr = cleanRightPart.substring(1, cleanRightPart.length() - 1).trim();
        validateSubQuery(subQueryStr);
        Object subQueryResult = ctx.database.executeQuery(subQueryStr, null);
        if (!(subQueryResult instanceof List<?> subRows)) {
            throw new IllegalArgumentException("HAVING subquery must return a list of rows: " + rightPart);
        }
        if (subRows.isEmpty() || !(subRows.get(0) instanceof Map<?, ?> firstMap) || firstMap.isEmpty()) {
            return null;
        }
        return firstMap.values().iterator().next();
    }

    private QueryParser.HavingCondition parseSingleHavingCondition(String condStr, ParseContext ctx,
                                                               List<QueryParser.AggregateFunction> aggregates,
                                                               String conjunction, boolean not) {
        QueryParser.OperatorInfo operatorInfo = findHavingOperator(condStr);
        if (operatorInfo == null) {
            throw new IllegalArgumentException("Invalid HAVING condition: no valid operator found in '" + condStr + "'");
        }

        String leftPart = condStr.substring(0, operatorInfo.index).trim();
        String rightPart = condStr.substring(operatorInfo.endIndex).trim();

        QueryParser.AggregateFunction aggregate = resolveAggregate(leftPart, ctx, aggregates);
        Object value = resolveHavingValue(rightPart, aggregate, ctx);
        QueryParser.Operator operator = parseOperator(operatorInfo.operator);

        return new QueryParser.HavingCondition(aggregate, operator, value, conjunction, not);
    }

    private String getNextToken(String str, int startIndex) {
        Pattern tokenPattern = Pattern.compile("(?s)(?:" + SubqueryConstants.QUOTED_STRING_PATTERN + "|" + SubqueryConstants.NON_WHITESPACE_RUN + ")");
        Matcher matcher = tokenPattern.matcher(str).region(startIndex, str.length());
        if (matcher.find()) {
            return matcher.group().trim();
        }
        return "";
    }
}
