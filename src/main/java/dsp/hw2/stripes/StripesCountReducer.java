package dsp.hw2.stripes;

import java.io.IOException;

import org.apache.hadoop.mapreduce.Reducer;

/*Job 1 reducer (and combiner when local aggregation is on):
merges all stripes of one prefix into Hsum = {w3 -> (count0, count1)}.
Memory: Hsum of a single prefix, which the assignment allows for stripes. */
public class StripesCountReducer extends Reducer<PrefixKey, CountStripe, PrefixKey, CountStripe> {

    private final CountStripe hsum = new CountStripe();

    @Override
    protected void reduce(PrefixKey prefix, Iterable<CountStripe> stripes, Context context)
            throws IOException, InterruptedException {

        hsum.clear();

        for (CountStripe stripe : stripes) {
            hsum.merge(stripe);
        }

        context.write(prefix, hsum);
    }
}
