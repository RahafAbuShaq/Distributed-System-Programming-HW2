package dsp.hw2.pairs;

import java.io.IOException;

import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.mapreduce.Mapper;

import dsp.hw2.JoinKey;
import dsp.hw2.JoinValue;
import dsp.hw2.RStats;

public class StatsJoinMapper extends Mapper<LongWritable, RStats, JoinKey, JoinValue> {

    private final JoinKey outputKey = new JoinKey();
    private final JoinValue outputValue = new JoinValue();

    @Override
    protected void map(LongWritable count, RStats stats, Context context)
            throws IOException, InterruptedException {
        outputKey.set(count.get(), JoinKey.STATS);
        outputValue.setStats(stats);
        context.write(outputKey, outputValue);
    }
}
