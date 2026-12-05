package diesel.fts;

import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

public final class Stemmer {

    private Stemmer() {
    }

    public static String stem(String word, Language language) {
        if (language == null) {
            throw new IllegalArgumentException("FTS language is required");
        }
        return switch (language) {
            case EN -> stemEnglish(word);
            case RU -> stemRussian(word);
        };
    }

    public static String stemEnglish(String word) {
        if (word == null || word.isEmpty()) {
            return "";
        }
        return new EnglishStemmer(word).stem();
    }

    public static String stemRussian(String word) {
        if (word == null || word.isEmpty()) {
            return "";
        }
        return new RussianStemmer(word).stem();
    }

    private static final class EnglishStemmer {

        private static final Set<String> INVARIANT = Set.of("sky", "news", "howe", "atlas", "cosmos", "bias", "andes");

        private static final Map<String, String> EXCEPTIONS = Map.ofEntries(
                Map.entry("skies", "sky"),
                Map.entry("dying", "die"),
                Map.entry("lying", "lie"),
                Map.entry("tying", "tie"),
                Map.entry("idly", "idl"),
                Map.entry("gently", "gentl"),
                Map.entry("ugly", "ugli"),
                Map.entry("early", "earli"),
                Map.entry("only", "onli"),
                Map.entry("singly", "singl"),
                Map.entry("cycling", "cycl"));

        private static final String[][] STEP2_R1 = {
                {"ational", "ate"}, {"tional", "tion"}, {"ence", "ent"}, {"anci", "ance"},
                {"izer", "ize"}, {"abli", "able"}, {"alli", "al"}, {"entli", "ent"},
                {"eli", "e"}, {"ousli", "ous"}, {"ization", "ize"}, {"ation", "ate"},
                {"ator", "ate"}, {"alism", "al"}, {"iveness", "ive"}, {"fulness", "ful"},
                {"ousness", "ous"}, {"aliti", "al"}, {"iviti", "ive"}, {"biliti", "ble"},
                {"logi", "log"}
        };

        private static final String[][] STEP2_R2 = {
                {"icate", "ic"}, {"iciti", "ic"}, {"ical", "ic"}, {"ful", ""}, {"ness", ""}
        };

        private static final String[][] STEP3_R1 = {
                {"ical", "ic"}, {"ness", ""}, {"ful", ""}
        };

        private static final String[][] STEP3_R2 = {
                {"ative", ""}, {"ization", "ize"}, {"ation", "ate"}, {"ator", "ate"},
                {"alism", "al"}, {"iveness", "ive"}, {"fulness", "ful"}, {"ousness", "ous"},
                {"aliti", "al"}, {"iviti", "ive"}, {"biliti", "ble"}, {"logi", "log"}
        };

        private static final String[] STEP4_R2 = {
                "ement", "ance", "ence", "able", "ible", "ment", "ant", "ent", "ism",
                "ate", "iti", "ous", "ive", "ize", "al", "er", "ic", "e", "l"
        };

        private final StringBuilder word;
        private final int r1;
        private final int r2;

        EnglishStemmer(String value) {
            String lower = value.toLowerCase(Locale.ROOT);
            this.word = new StringBuilder(lower);
            this.r1 = region(lower, 0, true);
            this.r2 = region(lower, r1, false);
        }

        String stem() {
            String original = word.toString();
            if (INVARIANT.contains(original) || EXCEPTIONS.containsKey(original)) {
                return EXCEPTIONS.getOrDefault(original, original);
            }
            if (word.length() <= 2) {
                return original;
            }
            step0();
            step1a();
            step1b();
            step1c();
            replaceFrom(STEP2_R1, r1);
            replaceFrom(STEP2_R2, r2);
            replaceFrom(STEP3_R1, r1);
            replaceFrom(STEP3_R2, r2);
            step4();
            step5();
            String result = word.toString();
            return EXCEPTIONS.getOrDefault(result, result);
        }

        private void step0() {
            if (ends("'s'")) {
                cut(3);
            } else if (ends("'s")) {
                cut(2);
            } else if (ends("'")) {
                cut(1);
            }
        }

        private void step1a() {
            if (ends("sses")) {
                cut(2);
            } else if (ends("ied") || ends("ies")) {
                String suffix = ends("ied") ? "ied" : "ies";
                replaceSuffix(suffix, word.length() - 3 > 1 ? "i" : "ie");
            } else if (ends("us") || ends("ss")) {
                return;
            } else if (ends("s") && hasVowel(0, word.length() - 2)) {
                cut(1);
            }
        }

        private void step1b() {
            if (endsIn("eedly", r1)) {
                replaceSuffix("eedly", "ee");
            } else if (endsIn("eed", r1)) {
                replaceSuffix("eed", "ee");
            } else if (endsIn("ingly", r1) && measure(0, word.length() - 5) > 0) {
                cut(5);
            } else if (endsIn("edly", r1) && measure(0, word.length() - 4) > 0) {
                cut(4);
            } else if (ends("ing") && hasVowel(0, word.length() - 3)) {
                cut(3);
                step1bExtra();
            } else if (ends("ed") && hasVowel(0, word.length() - 2)) {
                cut(2);
                step1bExtra();
            }
        }

        private void step1bExtra() {
            if (ends("at") || ends("bl") || ends("iz")) {
                word.append('e');
            } else if (endsDouble()) {
                cut(1);
            } else if (isShortSyllable(word.length()) && measure(0, word.length()) == 1) {
                word.append('e');
            }
        }

        private void step1c() {
            int length = word.length();
            if (length > 0) {
                char last = word.charAt(length - 1);
                if ((last == 'y' || last == 'Y') && hasVowel(0, length - 1)) {
                    word.setCharAt(length - 1, 'i');
                }
            }
        }

        private void step4() {
            for (String suffix : STEP4_R2) {
                if (endsIn(suffix, r2)) {
                    replaceSuffix(suffix, "");
                    return;
                }
            }
            if (endsIn("ion", r2) && isIonPrecededByST()) {
                replaceSuffix("ion", "");
            }
        }

        private boolean isIonPrecededByST() {
            int index = word.length() - 4;
            return index >= 0 && (word.charAt(index) == 's' || word.charAt(index) == 't');
        }

        private void step5() {
            int length = word.length();
            if (length > 0 && word.charAt(length - 1) == 'e') {
                int m = measure(0, length - 1);
                if (m > 1 || (m == 1 && !isShortSyllable(length - 1))) {
                    cut(1);
                }
            }
            if (ends("ll") && measure(0, word.length() - 1) > 1) {
                cut(1);
            }
        }

        private boolean replaceFrom(String[][] table, int region) {
            for (String[] rule : table) {
                if (endsIn(rule[0], region)) {
                    replaceSuffix(rule[0], rule[1]);
                    return true;
                }
            }
            return false;
        }

        private boolean ends(String suffix) {
            return word.length() >= suffix.length()
                    && word.substring(word.length() - suffix.length()).contentEquals(suffix);
        }

        private boolean endsIn(String suffix, int region) {
            int start = word.length() - suffix.length();
            return start >= 0 && start >= region && word.substring(start).contentEquals(suffix);
        }

        private void cut(int count) {
            word.setLength(Math.max(0, word.length() - count));
        }

        private void replaceSuffix(String suffix, String replacement) {
            cut(suffix.length());
            word.append(replacement);
        }

        private boolean endsDouble() {
            int length = word.length();
            if (length < 2 || word.charAt(length - 1) != word.charAt(length - 2)) {
                return false;
            }
            return "bdfgmnprt".indexOf(word.charAt(length - 1)) >= 0;
        }

        private boolean isShortSyllable(int length) {
            if (length < 3) {
                return false;
            }
            int last = length - 1;
            char first = word.charAt(last - 2);
            char middle = word.charAt(last - 1);
            char finalChar = word.charAt(last);
            return !isVowel(first, last - 2, word)
                    && isVowel(middle, last - 1, word)
                    && !isVowel(finalChar, last, word)
                    && finalChar != 'w' && finalChar != 'x' && finalChar != 'y';
        }

        private boolean hasVowel(int start, int end) {
            for (int i = start; i < end; i++) {
                if (isVowel(word.charAt(i), i, word)) {
                    return true;
                }
            }
            return false;
        }

        private int measure(int start, int end) {
            int measure = 0;
            boolean previousVowel = false;
            for (int i = start; i < end; i++) {
                boolean vowel = isVowel(word.charAt(i), i, word);
                if (previousVowel && !vowel) {
                    measure++;
                }
                previousVowel = vowel;
            }
            return measure;
        }

        private static boolean isVowel(char c, int index, CharSequence value) {
            return switch (c) {
                case 'a', 'e', 'i', 'o', 'u' -> true;
                case 'y' -> index > 0 && !isVowel(value.charAt(index - 1), index - 1, value);
                default -> false;
            };
        }

        private static int region(String value, int from, boolean checkPrefixes) {
            if (checkPrefixes) {
                for (String prefix : List.of("gener", "commun", "arsen")) {
                    if (value.startsWith(prefix)) {
                        return prefix.length();
                    }
                }
            }
            for (int i = from + 1; i < value.length(); i++) {
                if (!isVowel(value.charAt(i - 1), i - 1, value) && isVowel(value.charAt(i), i, value)) {
                    return i + 1;
                }
            }
            return value.length();
        }
    }

    private static final class RussianStemmer {

        private static final Set<String> PARTICIPLE_TAILS = Set.of(
                "", "ий", "ый", "ая", "яя", "ее", "ое", "ые", "ие", "ого", "его", "ому", "ему",
                "ым", "ими", "ыми", "ую", "юю", "ей", "ом", "ем", "их", "ых", "ою", "ею");

        private static final String[][] STEP1 = {
                {"ившись", "ывшись", "ивши", "ывши", "ив", "ыв", ""},
                {"ся", "сь", ""},
                {"еми", "ими", "ыми", "оми", "ее", "ие", "ые", "ое", "ей", "ий", "ый", "ой",
                        "ем", "им", "ым", "ом", "ег", "их", "ых", "ую", "юю", "ею", "ая", "яя", "ою", ""},
                {"ию", "ыю", "и"},
                {"иями", "ями", "ами", "ией", "ия", "ья", "ев", "ов", "ие", "ье", "ей", "ой",
                        "ий", "и", "ы", "а", "я", "ь", "й", "е", ""},
                {"ятся", "ются", "ились", "ылись", "уйте", "ите", "ете", "ешь", "ишь", "или",
                        "ыли", "ено", "ена", "ют", "ут", "ат", "ят", "ил", "ыл", "ит", "ыт",
                        "им", "ым", "ен", "ли", "ла", "на", "й", "и", "е", ""}
        };

        private static final String[] FINAL_R2 = {"ейше", "ейш", "ость", "ост", "и", "ы", "е", "ю", "я", "о", "у", "ь"};

        private final StringBuilder word;
        private final int r1;
        private final int r2;

        RussianStemmer(String value) {
            String normalized = value.toLowerCase(Locale.ROOT).replace('ё', 'е');
            this.word = new StringBuilder(normalized);
            this.r1 = region(normalized, 0);
            this.r2 = region(normalized, r1);
        }

        String stem() {
            if (word.length() <= 2) {
                return word.toString();
            }
            stripParticiple();
            for (String[] group : STEP1) {
                replaceFrom(group, r2);
            }
            if (word.length() >= 2 && word.charAt(word.length() - 1) == 'н'
                    && word.charAt(word.length() - 2) == 'н' && word.length() - 1 >= r2) {
                cut(1);
            }
            replaceFrom(FINAL_R2, r2);
            if (word.length() > 0 && word.charAt(word.length() - 1) == 'ь') {
                cut(1);
            }
            return word.toString();
        }

        private void stripParticiple() {
            for (String marker : new String[]{"ующ", "ющ", "ущ"}) {
                int index = word.indexOf(marker);
                if (index >= 3 && index >= r1) {
                    String tail = word.substring(index + marker.length());
                    if (PARTICIPLE_TAILS.contains(tail)) {
                        word.setLength(index);
                        return;
                    }
                }
            }
        }

        private boolean replaceFrom(String[] suffixes, int region) {
            for (int i = 0; i < suffixes.length - 1; i++) {
                String suffix = suffixes[i];
                if (endsIn(suffix, region)) {
                    cut(suffix.length());
                    word.append(suffixes[suffixes.length - 1]);
                    return true;
                }
            }
            return false;
        }

        private boolean endsIn(String suffix, int region) {
            int start = word.length() - suffix.length();
            return start >= 0 && start >= region && word.substring(start).contentEquals(suffix);
        }

        private void cut(int count) {
            word.setLength(Math.max(0, word.length() - count));
        }

        private static boolean isVowel(char c) {
            return "аеиоуыэюя".indexOf(c) >= 0;
        }

        private static int region(String value, int from) {
            for (int i = from + 1; i < value.length(); i++) {
                if (!isVowel(value.charAt(i - 1)) && isVowel(value.charAt(i))) {
                    return i + 1;
                }
            }
            return value.length();
        }
    }
}
