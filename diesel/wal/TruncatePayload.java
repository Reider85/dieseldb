package diesel.wal;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.io.Serializable;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * Payload of a WAL {@link WALOpcode#TRUNCATE} record (prompt4 #151).
 * Carries the complete pre-truncate row set and sequence values so the ARIES
 * undo phase can restore the table after a crash.
 */
public final class TruncatePayload {

    private final String tableName;
    private final List<Map<String, Object>> rows;
    private final Map<String, Long> sequenceValues;

    private TruncatePayload(String tableName, List<Map<String, Object>> rows,
                            Map<String, Long> sequenceValues) {
        this.tableName = tableName;
        this.rows = rows;
        this.sequenceValues = sequenceValues;
    }

    public String getTableName() {
        return tableName;
    }

    public List<Map<String, Object>> getRows() {
        return rows;
    }

    public Map<String, Long> getSequenceValues() {
        return sequenceValues;
    }

    public static byte[] serialize(String tableName, List<Map<String, Object>> rows,
                                   Map<String, Long> sequenceValues) throws IOException {
        Objects.requireNonNull(tableName, "tableName");
        Data data = new Data(tableName, rows, sequenceValues);
        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        try (ObjectOutputStream oos = new ObjectOutputStream(baos)) {
            oos.writeObject(data);
        }
        return baos.toByteArray();
    }

    public static TruncatePayload deserialize(byte[] bytes) {
        Objects.requireNonNull(bytes, "bytes");
        try (ObjectInputStream ois = new ObjectInputStream(new ByteArrayInputStream(bytes))) {
            Data data = (Data) ois.readObject();
            return new TruncatePayload(data.tableName, objectRows(data.rows), data.sequenceValues);
        } catch (IOException | ClassNotFoundException | ClassCastException e) {
            throw new IllegalArgumentException("Malformed TRUNCATE payload: " + e.getMessage(), e);
        }
    }

    @SuppressWarnings("unchecked")
    private static List<Map<String, Object>> objectRows(List<Map<String, Serializable>> rows) {
        return (List<Map<String, Object>>) (List<?>) rows;
    }

    private static final class Data implements Serializable {
        private static final long serialVersionUID = 1L;
        final String tableName;
        private final List<Map<String, Serializable>> rows = new ArrayList<>();
        private final Map<String, Long> sequenceValues = new HashMap<>();

        Data(String tableName, List<Map<String, Object>> rows, Map<String, Long> sequenceValues) {
            this.tableName = tableName;
            if (rows != null) {
                for (Map<String, Object> row : rows) {
                    this.rows.add(row == null ? null : serializableRow(row));
                }
            }
            if (sequenceValues != null) {
                this.sequenceValues.putAll(sequenceValues);
            }
        }

        @SuppressWarnings("unchecked")
        private static Map<String, Serializable> serializableRow(Map<String, Object> row) {
            return (Map<String, Serializable>) (Map<?, ?>) new LinkedHashMap<>(row);
        }
    }
}
