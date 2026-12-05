package dsp.hw2.stripes;

import java.io.IOException;
import java.util.Map;

import org.apache.hadoop.mapreduce.Mapper;

import dsp.hw2.JoinKey;
import dsp.hw2.JoinValue;
import dsp.hw2.PartCounts;

/*Job 3 mapper, trigram side: opens the Hsum stripe of one prefix and sends every trigram
to the group of its total count r = count0 + count1, where the statistics of r wait for it.
The join is by r, so its records are single trigrams in both implementations. */
public class StripesJoinMapper extends Mapper<PrefixKey, CountStripe, JoinKey, JoinValue> {

    private final JoinKey outputKey = new JoinKey();
    private final JoinValue outputValue = new JoinValue();

    @Override
    protected void map(PrefixKey prefix, CountStripe stripe, Context context)
            throws IOException, InterruptedException {

        String prefixText = prefix.toString() + " ";

        for (Map.Entry<String, PartCounts> entry : stripe.entries().entrySet()) {
            PartCounts counts = entry.getValue();

            outputKey.set(counts.getTotalCount(), JoinKey.TRIGRAM);
            outputValue.setTrigram(prefixText + entry.getKey(), counts.getCount0(), counts.getCount1());
            context.write(outputKey, outputValue);
        }
    }
}
