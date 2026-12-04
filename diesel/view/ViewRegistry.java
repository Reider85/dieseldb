package diesel.view;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

public final class ViewRegistry {

    public static final String VIEWS_TABLE = "DIESEL_VIEWS";
    public static final String VIEW_NAME_COLUMN = "VIEW_NAME";
    public static final String VIEW_SQL_COLUMN = "VIEW_SQL";

    private final Map<String, ViewDefinition> definitions = new ConcurrentHashMap<>();
    private final Set<String> dropped = ConcurrentHashMap.newKeySet();

    public void register(ViewDefinition definition) {
        definitions.put(definition.key(), definition);
        dropped.remove(definition.key());
    }

    public ViewDefinition getView(String viewName) {
        return definitions.get(ViewDefinition.key(viewName));
    }

    public String getDefinition(String viewName) {
        ViewDefinition definition = getView(viewName);
        return definition == null ? null : definition.getSelectSql();
    }

    public boolean isView(String viewName) {
        return viewName != null && definitions.containsKey(ViewDefinition.key(viewName));
    }

    public void remove(String viewName) {
        if (viewName != null) {
            String key = ViewDefinition.key(viewName);
            definitions.remove(key);
            if (!key.isEmpty()) {
                dropped.add(key);
            }
        }
    }

    public boolean isDropped(String viewName) {
        return viewName != null && dropped.contains(ViewDefinition.key(viewName));
    }

    public boolean hasDroppedViews() {
        return !dropped.isEmpty();
    }

    public List<ViewDefinition> getAllViews() {
        return new ArrayList<>(definitions.values());
    }

    public boolean isEmpty() {
        return definitions.isEmpty();
    }
}
