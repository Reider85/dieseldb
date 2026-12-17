package diesel.constraint;

import java.io.Serializable;
import java.util.ArrayList;
import java.util.List;
import java.util.regex.Pattern;

public final class SequenceDependencyChecker {
    private SequenceDependencyChecker() {
    }

    public record SequenceDependent(String tableName, String column, String expression)
            implements Serializable {
    }

    public static boolean referencesSequence(String expression, String sequenceName) {
        if (expression == null || sequenceName == null || sequenceName.isBlank()) {
            return false;
        }
        String pattern = "(?i)\\bNEXTVAL\\s*\\(\\s*(['\"]?)"
                + Pattern.quote(sequenceName.trim()) + "\\1\\s*\\)";
        return Pattern.compile(pattern).matcher(expression).find();
    }

    public static List<SequenceDependent> collectDependents(
            Iterable<SequenceDependent> candidates, String sequenceName) {
        List<SequenceDependent> result = new ArrayList<>();
        for (SequenceDependent candidate : candidates) {
            if (referencesSequence(candidate.expression(), sequenceName)) {
                result.add(candidate);
            }
        }
        return result;
    }

    public static String describe(List<SequenceDependent> dependents) {
        List<String> names = new ArrayList<>();
        for (SequenceDependent dependent : dependents) {
            names.add("DEFAULT NEXTVAL on " + dependent.tableName() + "." + dependent.column());
        }
        return String.join(", ", names);
    }
}
