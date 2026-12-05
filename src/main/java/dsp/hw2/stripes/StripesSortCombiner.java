package dsp.hw2.stripes;

import java.io.IOException;

import org.apache.hadoop.mapreduce.Reducer;

//Job 4 combiner: merges the probability stripes of one prefix inside a map task.
public class StripesSortCombiner extends Reducer<PrefixKey, ProbStripe, PrefixKey, ProbStripe> {

    private final ProbStripe merged = new ProbStripe();

    @Override
    protected void reduce(PrefixKey prefix, Iterable<ProbStripe> stripes, Context context)
            throws IOException, InterruptedException {

        merged.clear();

        for (ProbStripe stripe : stripes) {
            merged.merge(stripe);
        }

        context.write(prefix, merged);
    }
}
