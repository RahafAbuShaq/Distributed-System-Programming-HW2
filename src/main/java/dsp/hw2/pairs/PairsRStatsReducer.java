package dsp.hw2.pairs;

import java.io.IOException;

import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.mapreduce.Reducer;

import dsp.hw2.RStats;

//It receives the partial statistics from PairsRStatsMapper and adds together the values with the same count key
public class PairsRStatsReducer extends Reducer<LongWritable, RStats, LongWritable, RStats> {

    private final RStats total = new RStats();

    @Override
    protected void reduce(LongWritable count, Iterable<RStats> values, Context context)
            throws IOException, InterruptedException {

        total.set(0, 0, 0, 0);

        for (RStats value : values) {
            total.add(value);
        }

        context.write(count, total);
    }

}
