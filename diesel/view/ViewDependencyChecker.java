package diesel.view;

import java.util.LinkedHashSet;
import java.util.Set;

public final class ViewDependencyChecker {

    private final ViewRegistry registry;

    public ViewDependencyChecker(ViewRegistry registry) {
        this.registry = registry;
    }

    public Set<ViewDefinition> findDependents(String tableName) {
        String target = ViewDefinition.key(tableName);
        Set<ViewDefinition> result = new LinkedHashSet<>();
        for (ViewDefinition definition : registry.getAllViews()) {
            if (dependsOn(definition, target, new LinkedHashSet<>())) {
                result.add(definition);
            }
        }
        return result;
    }

    private boolean dependsOn(ViewDefinition definition, String target, Set<String> visiting) {
        String key = definition.key();
        if (!visiting.add(key)) {
            return false;
        }
        for (String source : definition.getSourceTables()) {
            if (source.equals(target)) {
                return true;
            }
            ViewDefinition sourceDefinition = registry.getView(source);
            if (sourceDefinition != null && dependsOn(sourceDefinition, target, visiting)) {
                return true;
            }
        }
        return false;
    }
}
