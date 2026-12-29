package diesel;

import diesel.array.ArraySql;
import diesel.expression.sql.CanonicalSqlRewriter;
import diesel.jsonb.JsonbSql;
import diesel.partition.PartitionPruningIntegration;
import diesel.sharding.DistributedQueryPlanner;
import diesel.types.TypeOperatorSql;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.util.HashMap;
import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Regression tests for java:S5998 (stack-overflow-prone regex repetitions). */
@Tag("query")
class RegexStackOverflowS5998Test {

    private static final int LONG_LENGTH = 10_000;

    private static Pattern pattern(Class<?> owner, String name) throws Exception {
        Field field = owner.getDeclaredField(name);
        field.setAccessible(true);
        return (Pattern) field.get(null);
    }

    @Test
    void arrayAndJsonbLiteralPatternsHandleTenThousandCharacters() throws Exception {
        String payload = "x".repeat(LONG_LENGTH);
        String longLiteral = "'" + payload + "'";
        assertTrue(ArraySql.CONTAINS_CONDITION.matcher("arr @> " + longLiteral).find());
        assertTrue(ArraySql.OVERLAP_CONDITION.matcher("arr && " + longLiteral).find());
        assertTrue(ArraySql.CONTAINED_BY_CONDITION.matcher("arr <@ " + longLiteral).find());
        assertTrue(ArraySql.CONCAT_ITEM.matcher("arr || " + longLiteral).matches());
        assertTrue(JsonbSql.EXTRACT_ITEM.matcher("doc ->> " + longLiteral).matches());
        assertTrue(JsonbSql.HAS_KEY_ITEM.matcher("jsonb_has_key(doc, " + longLiteral + ")").matches());
        assertTrue(JsonbSql.CONTAINS_CONDITION.matcher("doc @> " + longLiteral).find());
        assertTrue(JsonbSql.KEY_EXISTS_CONDITION.matcher("doc ? " + longLiteral).find());
        assertTrue(JsonbSql.EXTRACT_CONDITION.matcher("doc -> " + longLiteral + " = " + longLiteral).find());
        assertTrue(JsonbSql.CONTAINS_CONDITION.matcher("doc @> '" + "a''".repeat(LONG_LENGTH / 3) + "'").find());

        // Escaped quotes, escaped backslashes and a trailing backslash keep their original semantics
        assertEquals("'it''s'", matchGroup(JsonbSql.CONTAINS_CONDITION, "doc @> 'it''s'", 2));
        assertEquals("'a\\'", matchGroup(JsonbSql.CONTAINS_CONDITION, "doc @> 'a\\'", 2));
        assertEquals("'a\\'b'", matchGroup(JsonbSql.CONTAINS_CONDITION, "doc @> 'a\\'b'", 2));
    }

    @Test
    void typeOperatorBitValuePatternsHandleTenThousandBits() {
        String longBitLiteral = "'" + "1".repeat(LONG_LENGTH) + "'";
        assertTrue(TypeOperatorSql.BIT_SCALAR.matcher("SELECT " + longBitLiteral + " & " + longBitLiteral).matches());
        assertTrue(TypeOperatorSql.BIT_NOT_SCALAR.matcher("SELECT ~ " + longBitLiteral).matches());
        assertTrue(TypeOperatorSql.BIT_CONDITION.matcher("flags & " + longBitLiteral + " = " + longBitLiteral).find());
        assertTrue(TypeOperatorSql.BIT_PROJECTION_ITEM.matcher("flags & " + longBitLiteral + " AS MASK").matches());
        assertTrue(TypeOperatorSql.BIT_SCALAR.matcher("SELECT B'1010' # B'0101'").matches());
        assertFalse(TypeOperatorSql.BIT_SCALAR.matcher("SELECT '102' & B'101'").matches());
    }

    @Test
    void queryParserPatternsHandleLongSqlInputs() throws Exception {
        StringBuilder tables = new StringBuilder();
        for (int i = 0; i < 1000; i++) {
            if (i > 0) {
                tables.append(", ");
            }
            tables.append("T").append(i).append("_NAME");
        }
        assertTrue(pattern(QueryParser.class, "TRUNCATE_TABLE_PATTERN")
                .matcher("TRUNCATE TABLE " + tables + ";").matches());
        assertTrue(pattern(QueryParser.class, "CREATE_PUBLICATION_PATTERN")
                .matcher("CREATE PUBLICATION pub FOR TABLE " + tables + ";").matches());

        String body = "ID INT, " + "x".repeat(LONG_LENGTH);
        assertTrue(pattern(QueryParser.class, "CREATE_PARTITIONED_TABLE_PATTERN")
                .matcher("CREATE TABLE big (" + body + ") PARTITION BY RANGE (ID)").find());

        StringBuilder qualified = new StringBuilder("S0");
        for (int i = 1; i < 2500; i++) {
            qualified.append(".C").append(i);
        }
        assertTrue(qualified.length() > LONG_LENGTH);
        assertTrue(pattern(QueryParser.class, "FUNCTION_ARGUMENT_IDENTIFIER").matcher(qualified.toString()).matches());
    }

    @Test
    void arithmeticPartitionAndShardingPatternsHandleLongInputs() throws Exception {
        StringBuilder arithmetic = new StringBuilder("1");
        for (int i = 0; i < LONG_LENGTH / 10; i++) {
            arithmetic.append(" + 2");
        }
        assertTrue(pattern(CanonicalSqlRewriter.class, "NUMBER_ARITHMETIC")
                .matcher("= " + arithmetic).find());

        StringBuilder inList = new StringBuilder("CODE IN ('a'");
        for (int i = 0; i < LONG_LENGTH / 10; i++) {
            inList.append(", 'v").append(i).append("'");
        }
        inList.append(")");
        Method extractInFilters = PartitionPruningIntegration.class.getDeclaredMethod(
                "extractInFilters", String.class, Map.class);
        extractInFilters.setAccessible(true);
        Map<String, Object> filters = new HashMap<>();
        extractInFilters.invoke(null, inList.toString(), filters);
        assertEquals(1, filters.size());
        assertTrue(filters.containsKey("CODE_in"));

        StringBuilder column = new StringBuilder("A");
        for (int i = 0; i < LONG_LENGTH / 10; i++) {
            column.append(".B").append(i);
        }
        assertTrue(pattern(DistributedQueryPlanner.class, "SIMPLE_COLUMN").matcher(column.toString()).matches());
    }

    private static String matchGroup(Pattern pattern, String input, int group) {
        Matcher matcher = pattern.matcher(input);
        assertTrue(matcher.find(), "Expected match for " + input);
        return matcher.group(group);
    }
}
