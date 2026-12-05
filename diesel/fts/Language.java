package diesel.fts;

import java.util.Locale;

public enum Language {
    EN,
    RU;

    public String code() {
        return name().toLowerCase(Locale.ROOT);
    }

    public static Language from(String value) {
        if (value == null) {
            throw new IllegalArgumentException("FTS language is required");
        }
        return switch (value.trim().toLowerCase(Locale.ROOT)) {
            case "en", "eng", "english" -> EN;
            case "ru", "rus", "russian" -> RU;
            default -> throw new IllegalArgumentException("Unsupported FTS language: " + value);
        };
    }
}
