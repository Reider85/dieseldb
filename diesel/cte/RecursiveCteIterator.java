package diesel.cte;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Set;
import java.util.TreeMap;
import java.util.function.Consumer;
import java.util.function.Function;

import diesel.SqlKeywords;

public final class RecursiveCteIterator implements Iterator<List<Map<String, Object>>> {

    public record Term(String sql, boolean distinct) {}

    private final String cteName;
    private final List<Term> terms;
    private final Function<String, List<Map<String, Object>>> executor;
    private final Consumer<List<Map<String, Object>>> workingBinder;
    private final RecursiveCteTerminator terminator;
    private final Set<String> seen;
    private final Deque<List<Map<String, Object>>> pending = new ArrayDeque<>();

    private List<Map<String, Object>> working;
    private boolean anchorDone;
    private boolean exhausted;

    public RecursiveCteIterator(String cteName, List<Term> terms,
                                Function<String, List<Map<String, Object>>> executor,
                                Consumer<List<Map<String, Object>>> workingBinder,
                                RecursiveCteTerminator terminator) {
        if (terms == null || terms.isEmpty()) {
            throw new IllegalArgumentException("Recursive CTE requires at least one SELECT term");
        }
        this.cteName = cteName;
        this.terms = List.copyOf(terms);
        this.executor = executor;
        this.workingBinder = workingBinder;
        this.terminator = terminator == null ? new RecursiveCteTerminator() : terminator;
        boolean deduplicate = false;
        for (Term term : this.terms) {
            if (term.distinct()) {
                deduplicate = true;
            }
        }
        this.seen = deduplicate ? new HashSet<>() : null;
    }

    public String getCteName() {
        return cteName;
    }

    public RecursiveCteTerminator getTerminator() {
        return terminator;
    }

    public static List<Term> splitTerms(String body) {
        return new TermSplitter(body).split();
    }

    private static final class TermSplitter {

        private final String body;
        private final List<Term> terms = new ArrayList<>();
        private int depth;
        private boolean singleQuote;
        private boolean doubleQuote;
        private boolean nextDistinct;
        private int start;
        private int i;

        private TermSplitter(String body) {
            this.body = body;
        }

        private List<Term> split() {
            while (i < body.length()) {
                consumeChar();
            }
            String last = body.substring(start).trim();
            if (last.isEmpty()) {
                throw new IllegalArgumentException("Empty CTE term after UNION in " + body);
            }
            terms.add(new Term(last, nextDistinct));
            return List.copyOf(terms);
        }

        private void consumeChar() {
            char c = body.charAt(i);
            if (toggleQuotes(c)) {
                return;
            }
            if (singleQuote || doubleQuote) {
                i++;
                return;
            }
            if (c == '(') {
                depth++;
                i++;
                return;
            }
            if (c == ')') {
                depth--;
                i++;
                return;
            }
            if (depth == 0 && matchesKeyword(body, i, SqlKeywords.UNION)) {
                consumeUnion();
                return;
            }
            i++;
        }

        private boolean toggleQuotes(char c) {
            if (c == '\'' && !doubleQuote) {
                singleQuote = !singleQuote;
                i++;
                return true;
            }
            if (c == '"' && !singleQuote) {
                doubleQuote = !doubleQuote;
                i++;
                return true;
            }
            return false;
        }

        private void consumeUnion() {
            int after = skipWhitespace(body, i + SqlKeywords.UNION.length());
            boolean all = matchesKeyword(body, after, SqlKeywords.ALL);
            if (all) {
                after += SqlKeywords.ALL.length();
            }
            String sql = body.substring(start, i).trim();
            if (sql.isEmpty()) {
                throw new IllegalArgumentException("Empty CTE term before UNION in " + body);
            }
            terms.add(new Term(sql, nextDistinct));
            nextDistinct = !all;
            start = after;
            i = after;
        }
    }

    private static int skipWhitespace(String sql, int pos) {
        while (pos < sql.length() && Character.isWhitespace(sql.charAt(pos))) {
            pos++;
        }
        return pos;
    }

    private static boolean matchesKeyword(String sql, int pos, String word) {
        if (pos < 0 || pos + word.length() > sql.length()) {
            return false;
        }
        if (!sql.regionMatches(true, pos, word, 0, word.length())) {
            return false;
        }
        if (pos > 0 && !Character.isWhitespace(sql.charAt(pos - 1))) {
            return false;
        }
        int after = pos + word.length();
        return after >= sql.length()
                || (!Character.isLetterOrDigit(sql.charAt(after)) && sql.charAt(after) != '_');
    }

    @Override
    public boolean hasNext() {
        if (!pending.isEmpty()) {
            return true;
        }
        if (exhausted) {
            return false;
        }
        computeNext();
        return !pending.isEmpty();
    }

    @Override
    public List<Map<String, Object>> next() {
        if (!hasNext()) {
            throw new NoSuchElementException("No more rows for CTE " + cteName);
        }
        return pending.removeFirst();
    }

    private void computeNext() {
        if (!anchorDone) {
            anchorDone = true;
            List<Map<String, Object>> anchor = retain(execute(terms.get(0).sql()));
            if (anchor.isEmpty()) {
                exhausted = true;
                return;
            }
            working = anchor;
            pending.addLast(anchor);
            return;
        }
        if (working == null || working.isEmpty()) {
            exhausted = true;
            return;
        }
        List<Map<String, Object>> generated = new ArrayList<>();
        try {
            workingBinder.accept(working);
            for (int i = 1; i < terms.size(); i++) {
                Term term = terms.get(i);
                generated.addAll(retain(execute(term.sql())));
            }
        } finally {
            workingBinder.accept(null);
        }
        boolean stop = terminator.shouldStop(generated);
        if (generated.isEmpty()) {
            exhausted = true;
            return;
        }
        working = generated;
        pending.addLast(generated);
        if (stop) {
            exhausted = true;
        }
    }

    private List<Map<String, Object>> execute(String sql) {
        List<Map<String, Object>> rows = executor.apply(sql);
        return rows == null ? List.of() : rows;
    }

    private List<Map<String, Object>> retain(List<Map<String, Object>> rows) {
        if (seen == null) {
            return rows;
        }
        List<Map<String, Object>> kept = new ArrayList<>();
        for (Map<String, Object> row : rows) {
            if (seen.add(keyOf(row))) {
                kept.add(row);
            }
        }
        return kept;
    }

    private static String keyOf(Map<String, Object> row) {
        if (row == null) {
            return "null";
        }
        TreeMap<String, String> canonical = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
        for (Map.Entry<String, Object> entry : row.entrySet()) {
            canonical.put(String.valueOf(entry.getKey()), String.valueOf(entry.getValue()));
        }
        return canonical.toString();
    }
}
