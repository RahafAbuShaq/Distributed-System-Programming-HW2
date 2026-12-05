package dsp.hw2.stripes;

import java.io.IOException;
import java.util.AbstractMap;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;
import java.util.Map;

import org.apache.hadoop.io.DoubleWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Reducer;

/*Job 4 reducer: merges all stripes of one prefix into Hsum = {w3 -> P}, sorts it by
probability (descending, ties by w3) and writes "w1 w2 w3 TAB P" lines.
Prefixes arrive in (w1, w2) order, so the whole output follows the required order.
Memory: Hsum of a single prefix, which the assignment allows for stripes. */
public class StripesSortReducer extends Reducer<PrefixKey, ProbStripe, Text, DoubleWritable> {

    // Same tie-break as the pairs SortKey: w3 in Text (byte) order.
    private static final Comparator<Map.Entry<Text, Double>> BY_PROBABILITY_DESCENDING =
            new Comparator<Map.Entry<Text, Double>>() {
                @Override
                public int compare(Map.Entry<Text, Double> a, Map.Entry<Text, Double> b) {
                    int result = Double.compare(b.getValue(), a.getValue());
                    return result != 0 ? result : a.getKey().compareTo(b.getKey());
                }
            };

    private final ProbStripe hsum = new ProbStripe();
    private final Text outputTrigram = new Text();
    private final DoubleWritable outputProbability = new DoubleWritable();

    @Override
    protected void reduce(PrefixKey prefix, Iterable<ProbStripe> stripes, Context context)
            throws IOException, InterruptedException {

        hsum.clear();

        for (ProbStripe stripe : stripes) {
            hsum.merge(stripe);
        }

        List<Map.Entry<Text, Double>> sorted = new ArrayList<>(hsum.entries().size());
        for (Map.Entry<String, Double> entry : hsum.entries().entrySet()) {
            sorted.add(new AbstractMap.SimpleEntry<>(new Text(entry.getKey()), entry.getValue()));
        }
        Collections.sort(sorted, BY_PROBABILITY_DESCENDING);

        String prefixText = prefix.toString() + " ";

        for (Map.Entry<Text, Double> entry : sorted) {
            outputTrigram.set(prefixText + entry.getKey());
            outputProbability.set(entry.getValue());
            context.write(outputTrigram, outputProbability);
        }
    }
}
