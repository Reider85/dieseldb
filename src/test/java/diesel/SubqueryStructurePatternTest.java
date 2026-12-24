package diesel;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Tag("query")
class SubqueryStructurePatternTest {

    @Test
    void matchesSimpleAndQualifiedSelectFromSubqueries() {
        assertTrue(QueryParser.SUBQUERY_STRUCTURE_PATTERN.matcher("(SELECT a FROM t)").matches());
        assertTrue(QueryParser.SUBQUERY_STRUCTURE_PATTERN.matcher("  ( select a, b from schema.t where x = 1 )").matches());
    }

    @Test
    void rejectsProjectionWithoutFromAndNestedSubqueries() {
        assertFalse(QueryParser.SUBQUERY_STRUCTURE_PATTERN.matcher("(SELECT a)").matches());
        assertFalse(QueryParser.SUBQUERY_STRUCTURE_PATTERN.matcher("(SELECT a FROM (SELECT b FROM t))").matches());
    }
}
