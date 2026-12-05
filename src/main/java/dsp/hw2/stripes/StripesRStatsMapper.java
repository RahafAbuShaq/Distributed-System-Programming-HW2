package dsp.hw2.stripes;

import java.io.IOException;
import java.util.HashMap;
import java.util.Map;

import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.mapreduce.Mapper;

import dsp.hw2.PartCounts;
import dsp.hw2.RStats;

/*Job 2 mapper: reads the Hsum stripe of one prefix and emits, for every trigram in it,
its contributions to the statistics, keyed by the count r:
 - one type to N_r^0 and count1 instances to T_r^01, where r = count0
 - one type to N_r^1 and count0 instances to T_r^10, where r = count1

The key is r and not a stripe of trigrams per r: such a stripe would be the
r -> list of n-grams table, which we cannot assume fits in memory.

With local aggregation the contributions of one stripe are summed per r before they are
emitted. That map has at most two entries per trigram of the stripe, so it is bounded by
the Hsum size. */
public class StripesRStatsMapper extends Mapper<PrefixKey, CountStripe, LongWritable, RStats> {

    private static final String LOCAL_AGGREGATION = "hw2.local.aggregation";

    private final LongWritable countKey = new LongWritable();
    private final RStats contribution = new RStats();
    private final Map<Long, RStats> statsByCount = new HashMap<>();
    private boolean localAggregation;

    @Override
    protected void setup(Context context) {
        localAggregation = context.getConfiguration().getBoolean(LOCAL_AGGREGATION, true);
    }

    @Override
    protected void map(PrefixKey prefix, CountStripe stripe, Context context)
            throws IOException, InterruptedException {

        for (PartCounts counts : stripe.entries().values()) {
            long count0 = counts.getCount0();
            long count1 = counts.getCount1();

            // When both counts are equal, both contributions share one key, so they go in one record.
            if (count0 > 0 && count0 == count1) {
                contribute(count0, 1, count1, 1, count0, context);
                continue;
            }
            if (count0 > 0) {
                contribute(count0, 1, count1, 0, 0, context);
            }
            if (count1 > 0) {
                contribute(count1, 0, 0, 1, count0, context);
            }
        }

        if (localAggregation) {
            for (Map.Entry<Long, RStats> entry : statsByCount.entrySet()) {
                countKey.set(entry.getKey());
                context.write(countKey, entry.getValue());
            }
            statsByCount.clear();
        }
    }

    private void contribute(long r, long n0, long t01, long n1, long t10, Context context)
            throws IOException, InterruptedException {

        contribution.set(n0, t01, n1, t10);

        if (!localAggregation) {
            countKey.set(r);
            context.write(countKey, contribution);
            return;
        }

        RStats sum = statsByCount.get(r);
        if (sum == null) {
            sum = new RStats();
            statsByCount.put(r, sum);
        }
        sum.add(contribution);
    }
}
