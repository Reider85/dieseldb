package diesel.join;

import java.util.List;
import java.util.Map;
import java.util.function.Function;

public final class CrossApplyExecutor {

    private CrossApplyExecutor() {}

    public static List<Map<String, Map<String, Object>>> execute(
            List<Map<String, Map<String, Object>>> outerRows,
            String alias,
            Function<Map<String, Object>, List<Map<String, Object>>> innerRowSupplier) {
        return LateralJoinExecutor.execute(outerRows, alias, innerRowSupplier);
    }
}
