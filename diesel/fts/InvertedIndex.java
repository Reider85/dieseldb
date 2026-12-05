package diesel.fts;

import java.io.Serializable;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;

public final class InvertedIndex implements Serializable {

    private final Language language;
    private final Tokenizer tokenizer;
    private final Map<String, Map<Integer, int[]>> postings;
    private final Set<Integer> allRowIds;
    private final Map<Integer, Integer> documentLengths;
    private long totalLexemes;

    public InvertedIndex() {
        this(Language.EN);
    }

    public InvertedIndex(Language language) {
        this.language = language;
        this.tokenizer = new Tokenizer(language);
        this.postings = new HashMap<>();
        this.allRowIds = new HashSet<>();
        this.documentLengths = new HashMap<>();
    }

    public Language language() {
        return language;
    }

    public int indexedRowCount() {
        return allRowIds.size();
    }

    public boolean isEmpty() {
        return allRowIds.isEmpty();
    }

    public int documentFrequency(String term) {
        Map<Integer, int[]> rows = term == null ? null : postings.get(term);
        return rows == null ? 0 : rows.size();
    }

    public int termFrequency(String term, int rowId) {
        Map<Integer, int[]> rows = term == null ? null : postings.get(term);
        if (rows == null) {
            return 0;
        }
        int[] positions = rows.get(rowId);
        return positions == null ? 0 : positions.length;
    }

    public int documentLength(int rowId) {
        Integer length = documentLengths.get(rowId);
        return length == null ? 0 : length;
    }

    public double averageDocumentLength() {
        int count = indexedRowCount();
        return count == 0 ? 0.0 : (double) totalLexemes / count;
    }

    public void add(String text, int rowId) {
        List<Tokenizer.Lexeme> lexemes = tokenizer.lexemes(text);
        allRowIds.add(rowId);
        documentLengths.merge(rowId, lexemes.size(), Integer::sum);
        totalLexemes += lexemes.size();
        for (Tokenizer.Lexeme lexeme : lexemes) {
            Map<Integer, int[]> rows = postings.computeIfAbsent(lexeme.term(), key -> new TreeMap<>());
            rows.merge(rowId, new int[]{lexeme.position()}, InvertedIndex::appendPosition);
        }
    }

    public void remove(String text, int rowId) {
        if (allRowIds.remove(rowId)) {
            Integer length = documentLengths.remove(rowId);
            if (length != null) {
                totalLexemes -= length;
            }
        }
        for (Tokenizer.Lexeme lexeme : tokenizer.lexemes(text)) {
            Map<Integer, int[]> rows = postings.get(lexeme.term());
            if (rows != null) {
                rows.remove(rowId);
                if (rows.isEmpty()) {
                    postings.remove(lexeme.term());
                }
            }
        }
    }

    public List<Integer> search(TsQuery query) {
        if (query == null || query.isEmpty()) {
            return List.of();
        }
        if (query.kind() == TsQuery.Kind.TERM) {
            Map<Integer, int[]> rows = postings.get(query.terms().get(0));
            return rows == null ? List.of() : List.copyOf(rows.keySet());
        }
        List<Integer> result = new ArrayList<>(evaluate(query));
        Collections.sort(result);
        return List.copyOf(result);
    }

    public boolean matches(String text, TsQuery query) {
        if (query == null || query.isEmpty()) {
            return false;
        }
        Map<String, List<Integer>> positions = new HashMap<>();
        for (Tokenizer.Lexeme lexeme : tokenizer.lexemes(text)) {
            positions.computeIfAbsent(lexeme.term(), key -> new ArrayList<>()).add(lexeme.position());
        }
        return matchesDocument(query, positions);
    }

    private Set<Integer> evaluate(TsQuery query) {
        return switch (query.kind()) {
            case EMPTY -> Set.of();
            case TERM -> new HashSet<>(postings.getOrDefault(query.terms().get(0), Map.of()).keySet());
            case PHRASE -> evaluatePhrase(query.terms());
            case AND -> evaluateAnd(query.children());
            case OR -> evaluateOr(query.children());
            case NOT -> {
                Set<Integer> result = new HashSet<>(allRowIds);
                result.removeAll(evaluate(query.children().get(0)));
                yield result;
            }
        };
    }

    private Set<Integer> evaluateAnd(List<TsQuery> children) {
        List<Set<Integer>> sets = new ArrayList<>(children.size());
        for (TsQuery child : children) {
            Set<Integer> set = evaluate(child);
            if (set.isEmpty()) {
                return Set.of();
            }
            sets.add(set);
        }
        sets.sort(java.util.Comparator.comparingInt(Set::size));
        Set<Integer> result = new HashSet<>(sets.get(0));
        for (int i = 1; i < sets.size(); i++) {
            result.retainAll(sets.get(i));
        }
        return result;
    }

    private Set<Integer> evaluateOr(List<TsQuery> children) {
        Set<Integer> result = new HashSet<>();
        for (TsQuery child : children) {
            result.addAll(evaluate(child));
        }
        return result;
    }

    private Set<Integer> evaluatePhrase(List<String> terms) {
        if (terms.isEmpty()) {
            return Set.of();
        }
        Map<Integer, int[]> first = postings.get(terms.get(0));
        if (first == null) {
            return Set.of();
        }
        Set<Integer> result = new HashSet<>();
        for (Map.Entry<Integer, int[]> candidate : first.entrySet()) {
            if (matchesPhraseAt(candidate.getKey(), candidate.getValue(), terms)) {
                result.add(candidate.getKey());
            }
        }
        return result;
    }

    private boolean matchesPhraseAt(int rowId, int[] startingPositions, List<String> terms) {
        for (int i = 1; i < terms.size(); i++) {
            Map<Integer, int[]> rows = postings.get(terms.get(i));
            if (rows == null) {
                return false;
            }
            int[] positions = rows.get(rowId);
            if (positions == null) {
                return false;
            }
            boolean found = false;
            for (int position : startingPositions) {
                if (containsPosition(positions, position + i)) {
                    found = true;
                    break;
                }
            }
            if (!found) {
                return false;
            }
        }
        return true;
    }

    private boolean matchesDocument(TsQuery query, Map<String, List<Integer>> positions) {
        return switch (query.kind()) {
            case EMPTY -> false;
            case TERM -> positions.containsKey(query.terms().get(0));
            case PHRASE -> matchesDocumentPhrase(query.terms(), positions);
            case AND -> {
                boolean result = true;
                for (TsQuery child : query.children()) {
                    if (!matchesDocument(child, positions)) {
                        result = false;
                        break;
                    }
                }
                yield result;
            }
            case OR -> {
                boolean result = false;
                for (TsQuery child : query.children()) {
                    if (matchesDocument(child, positions)) {
                        result = true;
                        break;
                    }
                }
                yield result;
            }
            case NOT -> !matchesDocument(query.children().get(0), positions);
        };
    }

    private boolean matchesDocumentPhrase(List<String> terms, Map<String, List<Integer>> positions) {
        List<Integer> starting = positions.get(terms.get(0));
        if (starting == null) {
            return false;
        }
        for (int position : starting) {
            boolean matches = true;
            for (int i = 1; i < terms.size(); i++) {
                List<Integer> next = positions.get(terms.get(i));
                if (next == null || !next.contains(position + i)) {
                    matches = false;
                    break;
                }
            }
            if (matches) {
                return true;
            }
        }
        return false;
    }

    private static boolean containsPosition(int[] positions, int expected) {
        for (int position : positions) {
            if (position == expected) {
                return true;
            }
        }
        return false;
    }

    private static int[] appendPosition(int[] existing, int[] added) {
        int[] result = new int[existing.length + added.length];
        System.arraycopy(existing, 0, result, 0, existing.length);
        System.arraycopy(added, 0, result, existing.length, added.length);
        return result;
    }
}
