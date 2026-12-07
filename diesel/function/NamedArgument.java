package diesel.function;

import java.util.regex.Matcher;
import java.util.regex.Pattern;

public final class NamedArgument {
    private static final Pattern NAMED = Pattern.compile("(?is)^\\s*(\"[^\"]*\"|[A-Za-z_]\\w*)\\s*:=\\s*(.*)$");

    private final String name;
    private final String valueText;

    public NamedArgument(String name, String valueText) {
        this.name = name;
        this.valueText = valueText == null ? "" : valueText.trim();
    }

    public String name() {
        return name;
    }

    public String valueText() {
        return valueText;
    }

    public boolean isNamed() {
        return name != null;
    }

    public static NamedArgument parse(String text) {
        String value = text == null ? "" : text.trim();
        Matcher matcher = NAMED.matcher(value);
        if (!matcher.matches()) {
            return new NamedArgument(null, value);
        }
        String parsedName = matcher.group(1);
        if (parsedName.startsWith("\"") && parsedName.endsWith("\"")) {
            parsedName = parsedName.substring(1, parsedName.length() - 1);
        }
        return new NamedArgument(parsedName, matcher.group(2));
    }
}
