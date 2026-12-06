package diesel.function;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.ConcurrentHashMap;

public final class FunctionRegistry {
    private final ConcurrentHashMap<String, List<SqlFunction>> functions = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, Boolean> droppedNames = new ConcurrentHashMap<>();

    public boolean hasFunction(String name) {
        String key = SqlFunction.nameKey(name);
        if (functions.values().stream().flatMap(List::stream)
                .anyMatch(fn -> SqlFunction.nameKey(fn.getName()).equals(key))) {
            return true;
        }
        return droppedNames.containsKey(key);
    }

    public void register(SqlFunction function) {
        droppedNames.remove(SqlFunction.nameKey(function.getName()));
        String key = function.key();
        functions.compute(key, (ignored, existing) -> {
            List<SqlFunction> updated = existing == null ? new ArrayList<>() : new ArrayList<>(existing);
            updated.removeIf(candidate -> candidate.key().equals(key));
            updated.add(function);
            return List.copyOf(updated);
        });
    }

    public SqlFunction resolve(String name, List<Class<?>> argumentTypes) {
        List<SqlFunction> candidates = functions.get(SqlFunction.key(name, argumentTypes));
        if (candidates != null && !candidates.isEmpty()) {
            return candidates.get(0);
        }
        SqlFunction numericMatch = null;
        for (List<SqlFunction> overloads : functions.values()) {
            for (SqlFunction candidate : overloads) {
                if (!SqlFunction.nameKey(candidate.getName()).equals(SqlFunction.nameKey(name))
                        || !isCompatible(candidate.getParameterTypes(), argumentTypes)) {
                    continue;
                }
                if (numericMatch == null) {
                    numericMatch = candidate;
                }
            }
        }
        if (numericMatch != null) {
            return numericMatch;
        }
        throw new FunctionNotFoundException("Function not found: " + name + "(" + argumentTypes.size() + " args)");
    }

    public SqlFunction remove(String name, List<Class<?>> argumentTypes) {
        droppedNames.put(SqlFunction.nameKey(name), Boolean.TRUE);
        String key = SqlFunction.key(name, argumentTypes);
        List<SqlFunction> removed = functions.remove(key);
        if (removed != null && !removed.isEmpty()) {
            return removed.get(0);
        }
        for (var entry : functions.entrySet()) {
            List<SqlFunction> overloads = entry.getValue();
            for (SqlFunction candidate : overloads) {
                if (SqlFunction.nameKey(candidate.getName()).equals(SqlFunction.nameKey(name))
                        && candidate.getParameterTypes().size() == argumentTypes.size()
                        && isCompatible(candidate.getParameterTypes(), argumentTypes)) {
                    functions.remove(entry.getKey());
                    return candidate;
                }
            }
        }
        throw new FunctionNotFoundException("Function not found: " + name + "(" + argumentTypes.size() + " args)");
    }

    public List<SqlFunction> getAllFunctions() {
        List<SqlFunction> all = new ArrayList<>();
        functions.values().forEach(all::addAll);
        return Collections.unmodifiableList(all);
    }

    public void markDropped(String name) {
        droppedNames.put(SqlFunction.nameKey(name), Boolean.TRUE);
    }

    public java.util.Set<String> getDroppedNames() {
        return java.util.Set.copyOf(droppedNames.keySet());
    }

    public void clear() {
        functions.clear();
        droppedNames.clear();
    }

    private static boolean isCompatible(List<Class<?>> declared, List<Class<?>> actual) {
        if (declared.size() != actual.size()) {
            return false;
        }
        for (int i = 0; i < declared.size(); i++) {
            Class<?> expected = declared.get(i);
            Class<?> supplied = actual.get(i);
            if (expected.equals(supplied) || supplied == Object.class) {
                continue;
            }
            if (FunctionTypes.isNumeric(expected) && FunctionTypes.isNumeric(supplied)) {
                continue;
            }
            return false;
        }
        return true;
    }
}
