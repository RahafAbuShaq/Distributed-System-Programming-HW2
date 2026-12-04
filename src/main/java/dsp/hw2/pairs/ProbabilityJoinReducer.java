package dsp.hw2.pairs;

import java.io.IOException;
import java.util.Iterator;

import org.apache.hadoop.io.DoubleWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Reducer;

import dsp.hw2.JoinKey;
import dsp.hw2.JoinValue;
import dsp.hw2.RStats;

public class ProbabilityJoinReducer extends Reducer<JoinKey, JoinValue, Text, DoubleWritable> {

    private static final String N_TOTAL = "hw2.n.total";

    private long totalInstances;
    private final Text outputTrigram = new Text();
    private final DoubleWritable outputProbability = new DoubleWritable();

    @Override
    protected void setup(Context context) throws IOException {
        totalInstances = context.getConfiguration().getLong(N_TOTAL, -1);

        if (totalInstances <= 0) {
            throw new IOException("Total instance count N is missing or invalid");
        }
    }

    @Override
    protected void reduce(JoinKey key, Iterable<JoinValue> values, Context context)
            throws IOException, InterruptedException {

        Iterator<JoinValue> iterator = values.iterator();

        if (!iterator.hasNext()) {
            return;
        }

        JoinValue first = iterator.next();

        // If there is no statistics record for this r, the formula has a zero denominator.
        if (first.getType() != JoinKey.STATS) {
            return;
        }

        // Copy these numbers now; Hadoop may reuse the value object as we iterate.
        RStats stats = first.getStats();
        long n0 = stats.getN0();
        long t01 = stats.getT01();
        long n1 = stats.getN1();
        long t10 = stats.getT10();

        long typeCount = n0 + n1;
        if (typeCount == 0) {
            return;
        }

        double probability
                = (double) (t01 + t10) / ((double) totalInstances * typeCount);

        while (iterator.hasNext()) {
            JoinValue value = iterator.next();

            if (value.getType() == JoinKey.TRIGRAM) {
                outputTrigram.set(value.getTrigram());
                outputProbability.set(probability);
                context.write(outputTrigram, outputProbability);
            }
        }
    }
}
