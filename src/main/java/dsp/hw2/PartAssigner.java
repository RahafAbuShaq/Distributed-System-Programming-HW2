package dsp.hw2;

public class PartAssigner {

    private PartAssigner() {
    }

    public static int partOf(NgramRecord record) {
        String rowId = record.ngram + "\t" + record.year;
        return Math.floorMod(rowId.hashCode(), 2);
    }
    //The assigner turns the trigram and year into a Java hash number,
    //then takes that number’s remainder after dividing by 2

}
