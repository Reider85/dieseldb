package diesel.view;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

public final class ViewRegistry {

    public static final String VIEWS_TABLE = "DIESEL_VIEWS";
    public static final String VIEW_NAME_COLUMN = "VIEW_NAME";
    public static final String VIEW_SQL_COLUMN = "VIEW_SQL";

    private final Map<String, ViewDefinition> definitions = new ConcurrentHashMap<>();

    public void register(ViewDefinition definition) {
        definitions.put(definition.key(), definition);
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
            definitions.remove(ViewDefinition.key(viewName));
        }
    }

    public List<ViewDefinition> getAllViews() {
        return new ArrayList<>(definitions.values());
    }

    public boolean isEmpty() {
        return definitions.isEmpty();
    }
}
