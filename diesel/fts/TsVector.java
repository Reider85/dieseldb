package diesel.fts;

import java.util.ArrayList;
import java.util.List;

public final class TsVector {

    public record Entry(String term, int position) {
    }

    private final List<Entry> entries;

    public TsVector() {
        this.entries = List.of();
    }

    public TsVector(List<Tokenizer.Lexeme> lexemes) {
        List<Entry> values = new ArrayList<>(lexemes.size());
        for (Tokenizer.Lexeme lexeme : lexemes) {
            values.add(new Entry(lexeme.term(), lexeme.position()));
        }
        this.entries = List.copyOf(values);
    }

    public static TsVector from(String text, Language language) {
        return new TsVector(new Tokenizer(language).lexemes(text));
    }

    public List<Entry> entries() {
        return entries;
    }

    public List<String> terms() {
        List<String> terms = new ArrayList<>(entries.size());
        for (Entry entry : entries) {
            terms.add(entry.term());
        }
        return List.copyOf(terms);
    }

    public int size() {
        return entries.size();
    }

    public boolean isEmpty() {
        return entries.isEmpty();
    }

    @Override
    public String toString() {
        StringBuilder out = new StringBuilder();
        for (Entry entry : entries) {
            if (out.length() > 0) {
                out.append(' ');
            }
            out.append('\'').append(entry.term().replace("'", "''")).append('\'').append(':').append(entry.position());
        }
        return out.toString();
    }
}
