package dsp.hw2.stripes;

import java.io.DataInput;
import java.io.DataOutput;
import java.io.IOException;
import java.util.HashMap;
import java.util.Map;

import org.apache.hadoop.io.Text;
import org.apache.hadoop.io.Writable;

import dsp.hw2.PartCounts;

//A count stripe of one prefix (w1, w2): every next word w3 with its counts in part 0 and part 1.
public class CountStripe implements Writable {

    private final Map<String, PartCounts> counts = new HashMap<>();

    public CountStripe() {
    }

    public void clear() {
        counts.clear();
    }

    public void add(String w3, long count0, long count1) {
        PartCounts current = counts.get(w3);
        if (current == null) {
            counts.put(w3, new PartCounts(count0, count1));
        } else {
            current.set(current.getCount0() + count0, current.getCount1() + count1);
        }
    }

    //Element-wise sum of two stripes.
    public void merge(CountStripe other) {
        for (Map.Entry<String, PartCounts> entry : other.counts.entrySet()) {
            add(entry.getKey(), entry.getValue().getCount0(), entry.getValue().getCount1());
        }
    }

    public Map<String, PartCounts> entries() {
        return counts;
    }

    @Override
    public void write(DataOutput out) throws IOException {
        out.writeInt(counts.size());
        for (Map.Entry<String, PartCounts> entry : counts.entrySet()) {
            Text.writeString(out, entry.getKey());
            entry.getValue().write(out);
        }
    }

    @Override
    public void readFields(DataInput in) throws IOException {
        counts.clear();
        int size = in.readInt();
        for (int i = 0; i < size; i++) {
            String w3 = Text.readString(in);
            PartCounts value = new PartCounts();
            value.readFields(in);
            counts.put(w3, value);
        }
    }
}
