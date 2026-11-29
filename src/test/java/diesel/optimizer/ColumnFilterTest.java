package diesel.optimizer;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Tag("query-full")
class ColumnFilterTest {

    @Test
    void inListWithNullElementDropsNull() {
        ColumnFilter filter = ColumnFilter.in("AGE", Arrays.asList(50, null, 52));
        assertEquals(List.of(50, 52), filter.getInValues());
    }

    @Test
    void inListWithOnlyNullBecomesEmpty() {
        ColumnFilter filter = ColumnFilter.in("AGE", Arrays.asList((Object) null));
        assertTrue(filter.getInValues().isEmpty());
    }
}
