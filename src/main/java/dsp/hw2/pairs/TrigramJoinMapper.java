package dsp.hw2.pairs;

import java.io.IOException;

import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Mapper;

import dsp.hw2.JoinKey;
import dsp.hw2.JoinValue;
import dsp.hw2.PartCounts;

public class TrigramJoinMapper
        extends Mapper<Text, PartCounts, JoinKey, JoinValue> {

    private final JoinKey outputKey = new JoinKey();
    private final JoinValue outputValue = new JoinValue();

    @Override
    protected void map(Text trigram, PartCounts counts, Context context)
            throws IOException, InterruptedException {
        long count0 = counts.getCount0();
        long count1 = counts.getCount1();

        outputKey.set(counts.getTotalCount(), JoinKey.TRIGRAM);
        outputValue.setTrigram(trigram.toString(), count0, count1);
        context.write(outputKey, outputValue);
    }
}
