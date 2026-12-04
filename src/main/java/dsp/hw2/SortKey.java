package dsp.hw2;

import java.io.DataInput;
import java.io.DataOutput;
import java.io.IOException;

import org.apache.hadoop.io.Text;
import org.apache.hadoop.io.WritableComparable;
import org.apache.hadoop.io.WritableComparator;

public class SortKey implements WritableComparable<SortKey> {

    private final Text w1 = new Text();
    private final Text w2 = new Text();
    private final Text w3 = new Text();
    private double probability;

    public SortKey() {
    }

    public void set(String w1, String w2, String w3, double probability) {
        this.w1.set(w1);
        this.w2.set(w2);
        this.w3.set(w3);
        this.probability = probability;
    }

    @Override
    public int compareTo(SortKey other) {
        int result = w1.compareTo(other.w1);
        if (result != 0) {
            return result;
        }

        result = w2.compareTo(other.w2);
        if (result != 0) {
            return result;
        }

        result = Double.compare(other.probability, probability);
        if (result != 0) {
            return result;
        }

        return w3.compareTo(other.w3);
    }

    @Override
    public void write(DataOutput out) throws IOException {
        w1.write(out);
        w2.write(out);
        w3.write(out);
        out.writeDouble(probability);
    }

    @Override
    public void readFields(DataInput in) throws IOException {
        w1.readFields(in);
        w2.readFields(in);
        w3.readFields(in);
        probability = in.readDouble();
    }

    @Override
    public String toString() {
        return w1 + " " + w2 + " " + w3 + "\t" + probability;
    }

    public static class SortComparator extends WritableComparator {

        public SortComparator() {
            super(SortKey.class, true);
        }
    }
}
