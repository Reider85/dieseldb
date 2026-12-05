package diesel.fts;

import java.util.ArrayList;
import java.util.List;

public final class TsQueryParser {

    private final String text;
    private final Tokenizer tokenizer;
    private final boolean implicitOr;
    private int position;

    private TsQueryParser(String text, Language language, boolean implicitOr) {
        this.text = text;
        this.tokenizer = new Tokenizer(language);
        this.implicitOr = implicitOr;
    }

    public static TsQuery parse(String expression, Language language, boolean implicitOr) {
        if (expression == null || expression.isBlank()) {
            return TsQuery.empty();
        }
        TsQueryParser parser = new TsQueryParser(expression, language, implicitOr);
        TsQuery result = parser.parseOr();
        parser.skipWhitespace();
        if (parser.position < parser.text.length()) {
            throw new IllegalArgumentException("Invalid FTS query near: " + parser.text.substring(parser.position));
        }
        return result;
    }

    private TsQuery parseOr() {
        List<TsQuery> parts = new ArrayList<>();
        parts.add(parseAnd());
        while (true) {
            skipWhitespace();
            if (consume('|')) {
                parts.add(parseAnd());
            } else if (implicitOr && startsAtom(peek())) {
                parts.add(parseAnd());
            } else {
                break;
            }
        }
        return combine(TsQuery.Kind.OR, parts);
    }

    private TsQuery parseAnd() {
        List<TsQuery> parts = new ArrayList<>();
        parts.add(parseUnary());
        while (true) {
            skipWhitespace();
            if (consume('&')) {
                parts.add(parseUnary());
            } else {
                break;
            }
        }
        return combine(TsQuery.Kind.AND, parts);
    }

    private TsQuery parseUnary() {
        skipWhitespace();
        if (consume('!')) {
            return TsQuery.not(parseUnary());
        }
        if (consume('(')) {
            TsQuery inner = parseOr();
            skipWhitespace();
            if (!consume(')')) {
                throw new IllegalArgumentException("Unclosed parenthesis in FTS query: " + text);
            }
            return inner;
        }
        return parseAtom();
    }

    private TsQuery parseAtom() {
        skipWhitespace();
        if (position >= text.length()) {
            return TsQuery.empty();
        }
        char current = text.charAt(position);
        if (current == '"') {
            position++;
            StringBuilder quoted = new StringBuilder();
            while (position < text.length() && text.charAt(position) != '"') {
                quoted.append(text.charAt(position++));
            }
            if (position < text.length()) {
                position++;
            }
            List<String> terms = tokenizer.tokenize(quoted.toString());
            return terms.isEmpty() ? TsQuery.empty() : TsQuery.phrase(terms);
        }
        int start = position;
        while (position < text.length()) {
            char c = text.charAt(position);
            if (Character.isWhitespace(c) || c == '&' || c == '|' || c == '!' || c == '(' || c == ')') {
                break;
            }
            position++;
        }
        if (start == position) {
            throw new IllegalArgumentException("Invalid FTS query near: " + text.substring(position));
        }
        List<String> terms = tokenizer.tokenize(text.substring(start, position));
        return terms.isEmpty() ? TsQuery.empty() : TsQuery.term(terms.get(0));
    }

    private static TsQuery combine(TsQuery.Kind kind, List<TsQuery> parts) {
        if (parts.size() == 1) {
            return parts.get(0);
        }
        return kind == TsQuery.Kind.OR ? TsQuery.or(parts) : TsQuery.and(parts);
    }

    private static boolean startsAtom(char c) {
        return Character.isLetterOrDigit(c) || c == '"' || c == '(' || c == '!';
    }

    private void skipWhitespace() {
        while (position < text.length() && Character.isWhitespace(text.charAt(position))) {
            position++;
        }
    }

    private boolean consume(char expected) {
        skipWhitespace();
        if (position < text.length() && text.charAt(position) == expected) {
            position++;
            return true;
        }
        return false;
    }

    private char peek() {
        return position < text.length() ? text.charAt(position) : '\0';
    }
}
