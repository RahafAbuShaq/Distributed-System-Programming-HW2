package dsp.hw2;

public class NgramRecord {

    public final String w1;
    public final String w2;
    public final String w3;
    /**
     * The n-gram exactly as it appears in the input ("w1 w2 w3").
     */
    public final String ngram;
    public final int year;
    public final long count;

    private NgramRecord(String w1, String w2, String w3, String ngram, int year, long count) {
        this.w1 = w1;
        this.w2 = w2;
        this.w3 = w3;
        this.ngram = ngram;
        this.year = year;
        this.count = count;
    }

    public static NgramRecord parse(String line) {
        if (line == null) {
            return null;
        }
        int tab1 = line.indexOf('\t');
        if (tab1 <= 0) {
            return null;
        }
        int tab2 = line.indexOf('\t', tab1 + 1);
        if (tab2 < 0) {
            return null;
        }
        int tab3 = line.indexOf('\t', tab2 + 1);
        String ngram = line.substring(0, tab1);
        String yearField = line.substring(tab1 + 1, tab2);
        String countField = tab3 < 0 ? line.substring(tab2 + 1) : line.substring(tab2 + 1, tab3);

        int sp1 = ngram.indexOf(' ');
        if (sp1 <= 0) {
            return null;
        }
        int sp2 = ngram.indexOf(' ', sp1 + 1);
        if (sp2 < 0 || sp2 == sp1 + 1 || sp2 == ngram.length() - 1) {
            return null;
        }
        if (ngram.indexOf(' ', sp2 + 1) >= 0) {
            return null;
        }

        int year;
        long count;
        try {
            year = Integer.parseInt(yearField.trim());
            count = Long.parseLong(countField.trim());
        } catch (NumberFormatException e) {
            return null;
        }
        if (count <= 0) {
            return null;
        }
        return new NgramRecord(ngram.substring(0, sp1), ngram.substring(sp1 + 1, sp2),
                ngram.substring(sp2 + 1), ngram, year, count);
    }
    //the data row looks roughly like: the cat sat    2000    5    3    2
    //trigram, year, match count, page count, volume count
    //ignore the last two fields, we only care about the first three fields -> returns null -skip it 
}
