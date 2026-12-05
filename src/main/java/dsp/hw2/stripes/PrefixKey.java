package dsp.hw2.stripes;

import java.io.DataInput;
import java.io.DataOutput;
import java.io.IOException;

import org.apache.hadoop.io.Text;
import org.apache.hadoop.io.WritableComparable;

//The stripes key: the first two words (w1, w2) of a trigram.
//It is ordered by w1 and then by w2, the same order as the final output.
public class PrefixKey implements WritableComparable<PrefixKey> {

    private final Text w1 = new Text();
    private final Text w2 = new Text();

    public PrefixKey() {
    }

    public void set(String w1, String w2) {
        this.w1.set(w1);
        this.w2.set(w2);
    }

    @Override
    public int compareTo(PrefixKey other) {
        int result = w1.compareTo(other.w1);
        return result != 0 ? result : w2.compareTo(other.w2);
    }

    @Override
    public boolean equals(Object other) {
        return other instanceof PrefixKey && compareTo((PrefixKey) other) == 0;
    }

    // The default partitioner uses hashCode, so it must depend only on the words.
    @Override
    public int hashCode() {
        return w1.hashCode() * 31 + w2.hashCode();
    }

    @Override
    public void write(DataOutput out) throws IOException {
        w1.write(out);
        w2.write(out);
    }

    @Override
    public void readFields(DataInput in) throws IOException {
        w1.readFields(in);
        w2.readFields(in);
    }

    @Override
    public String toString() {
        return w1 + " " + w2;
    }
}
