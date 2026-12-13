package diesel.benchmarks.compare;

import diesel.benchmarks.tpch.TpcHDataset;

import java.sql.SQLException;
import java.util.List;
import java.util.Map;

/** Minimal contract for an external database taking part in the TPC comparison. */
interface ExternalDatabase extends AutoCloseable {

    String engine();

    void load(TpcHDataset dataset) throws SQLException;

    List<Map<String, Object>> query(String sql) throws SQLException;

    @Override
    void close() throws SQLException;
}
