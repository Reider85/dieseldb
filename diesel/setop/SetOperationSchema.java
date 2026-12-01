package diesel.setop;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

public final class SetOperationSchema {
    private static final Object NULL_KEY = new Object() {
        @Override
        public String toString() {
            return "NULL";
        }
    };

    private final List<String> declaredColumns;
    private final List<Class<?>> expectedTypes = new ArrayList<>();
    private List<String> columns;

    public SetOperationSchema(List<String> declaredColumns) {
        this.declaredColumns = List.copyOf(declaredColumns);
    }

    public List<String> getColumns() {
        return columns == null ? List.of() : Collections.unmodifiableList(columns);
    }

    public Map<String, Object> normalize(Map<String, Object> row, int branchIndex) {
        return normalize(row, branchIndex, "UNION");
    }

    public Map<String, Object> normalize(Map<String, Object> row, int branchIndex, String operationLabel) {
        if (columns == null) {
            initialize(row);
        }
        if (row.size() != columns.size()) {
            throw new IllegalArgumentException(operationLabel + " column count mismatch: first SELECT has "
                    + columns.size() + " columns, SELECT " + (branchIndex + 1) + " has " + row.size());
        }
        int index = 0;
        for (Object value : row.values()) {
            checkType(index, value, branchIndex, operationLabel);
            index++;
        }
        boolean sameKeys = true;
        index = 0;
        for (String key : row.keySet()) {
            if (!key.equalsIgnoreCase(columns.get(index++))) {
                sameKeys = false;
                break;
            }
        }
        if (sameKeys) {
            return row;
        }
        Map<String, Object> normalized = new LinkedHashMap<>();
        index = 0;
        for (Object value : row.values()) {
            normalized.put(columns.get(index++), value);
        }
        return normalized;
    }

    public List<Object> dedupKey(Map<String, Object> normalizedRow) {
        List<Object> key = new ArrayList<>(normalizedRow.size());
        for (Object value : normalizedRow.values()) {
            key.add(canonicalValue(value));
        }
        return key;
    }

    private void initialize(Map<String, Object> row) {
        List<String> names = new ArrayList<>();
        if (!declaredColumns.isEmpty() && declaredColumns.size() == row.size()) {
            names.addAll(declaredColumns);
        } else {
            names.addAll(row.keySet());
        }
        columns = List.copyOf(names);
        for (int i = 0; i < columns.size(); i++) {
            expectedTypes.add(null);
        }
    }

    private void checkType(int index, Object value, int branchIndex, String operationLabel) {
        if (value == null) {
            return;
        }
        Class<?> expected = expectedTypes.get(index);
        Class<?> actual = value.getClass();
        if (expected == null) {
            expectedTypes.set(index, actual);
            return;
        }
        if (expected == actual) {
            return;
        }
        if (Number.class.isAssignableFrom(expected) && Number.class.isAssignableFrom(actual)) {
            return;
        }
        if ((expected == String.class || expected == Character.class)
                && (actual == String.class || actual == Character.class)) {
            return;
        }
        throw new IllegalArgumentException(operationLabel + " type mismatch in SELECT " + (branchIndex + 1)
                + " at column '" + columns.get(index) + "': expected " + expected.getSimpleName()
                + " but got " + actual.getSimpleName());
    }

    private static Object canonicalValue(Object value) {
        if (value == null) {
            return NULL_KEY;
        }
        if (value instanceof BigDecimal decimal) {
            return decimal.stripTrailingZeros().toPlainString();
        }
        if (value instanceof Number number) {
            return new BigDecimal(number.toString()).stripTrailingZeros().toPlainString();
        }
        if (value instanceof Character character) {
            return character.toString();
        }
        return value;
    }
}
