package dsp.hw2.pairs;

import java.io.IOException;

import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Reducer;

import dsp.hw2.PartCounts;

public class PairsCountReducer extends Reducer<Text, PartCounts, Text, PartCounts> {

    private final PartCounts total = new PartCounts();

    @Override
    protected void reduce(Text trigram, Iterable<PartCounts> values, Context context)
            throws IOException, InterruptedException {

        total.set(0, 0);

        for (PartCounts value : values) {
            total.add(value);
        }

        context.write(trigram, total);
    }
}
