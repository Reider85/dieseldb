package diesel.fts;

public final class Bm25Calculator {

    public static final double K1 = 1.5;
    public static final double B = 0.75;

    private Bm25Calculator() {
    }

    public static double idf(int documentFrequency, int documentCount) {
        if (documentFrequency <= 0 || documentCount <= 0) {
            return 0.0;
        }
        return Math.log(1.0 + (documentCount - documentFrequency + 0.5) / (documentFrequency + 0.5));
    }

    public static double score(int termFrequency, int documentFrequency, int documentCount,
                               int documentLength, double averageDocumentLength) {
        if (termFrequency <= 0 || documentFrequency <= 0 || documentCount <= 0
                || documentLength < 0 || averageDocumentLength <= 0.0) {
            return 0.0;
        }
        double lengthRatio = documentLength / averageDocumentLength;
        double denominator = termFrequency + K1 * (1.0 - B + B * lengthRatio);
        return idf(documentFrequency, documentCount) * (termFrequency * (K1 + 1.0)) / denominator;
    }
}
