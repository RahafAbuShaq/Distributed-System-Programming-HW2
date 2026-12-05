package dsp.hw2.stripes;

import java.io.DataInput;
import java.io.DataOutput;
import java.io.IOException;
import java.util.HashMap;
import java.util.Map;

import org.apache.hadoop.io.Text;
import org.apache.hadoop.io.Writable;

//A probability stripe of one prefix (w1, w2): every next word w3 with P(w1 w2 w3).
public class ProbStripe implements Writable {

    private final Map<String, Double> probabilities = new HashMap<>();

    public ProbStripe() {
    }

    public void clear() {
        probabilities.clear();
    }

    public void put(String w3, double probability) {
        probabilities.put(w3, probability);
    }

    //Every trigram has exactly one probability, so merging never combines two values.
    public void merge(ProbStripe other) {
        probabilities.putAll(other.probabilities);
    }

    public Map<String, Double> entries() {
        return probabilities;
    }

    @Override
    public void write(DataOutput out) throws IOException {
        out.writeInt(probabilities.size());
        for (Map.Entry<String, Double> entry : probabilities.entrySet()) {
            Text.writeString(out, entry.getKey());
            out.writeDouble(entry.getValue());
        }
    }

    @Override
    public void readFields(DataInput in) throws IOException {
        probabilities.clear();
        int size = in.readInt();
        for (int i = 0; i < size; i++) {
            String w3 = Text.readString(in);
            probabilities.put(w3, in.readDouble());
        }
    }
}
