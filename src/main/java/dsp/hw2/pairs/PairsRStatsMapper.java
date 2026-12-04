package dsp.hw2.pairs;

import java.io.IOException;

import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Mapper;

import dsp.hw2.PartCounts;
import dsp.hw2.RStats;

/*it’s the second job’s mapper.
 It reads one trigram and its two counts from Job 1, 
then creates partial statistics for each part. 
this mapper is building the formula’s statistics.*/
public class PairsRStatsMapper extends Mapper<Text, PartCounts, LongWritable, RStats> {

    private final LongWritable countKey = new LongWritable();
    private final RStats contribution = new RStats();

    @Override
    protected void map(Text trigram, PartCounts counts, Context context)
            throws IOException, InterruptedException {

        long count0 = counts.getCount0();
        long count1 = counts.getCount1();

        if (count0 > 0) {
            countKey.set(statsBucket(count0));
            contribution.set(1, count1, 0, 0);
            context.write(countKey, contribution);
        }

        if (count1 > 0) {
            countKey.set(statsBucket(count1));
            contribution.set(0, 0, 1, count0);
            context.write(countKey, contribution);
        }
    }

    static long statsBucket(long splitCount) {
        return splitCount;
    }
}
