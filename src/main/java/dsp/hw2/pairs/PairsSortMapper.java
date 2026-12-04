package dsp.hw2.pairs;

import java.io.IOException;

import org.apache.hadoop.io.DoubleWritable;
import org.apache.hadoop.io.NullWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Mapper;

import dsp.hw2.SortKey;

public class PairsSortMapper
        extends Mapper<Text, DoubleWritable, SortKey, NullWritable> {

    private final SortKey outputKey = new SortKey();

    @Override
    protected void map(Text trigram, DoubleWritable probability, Context context)
            throws IOException, InterruptedException {

        String[] words = trigram.toString().trim().split("\\s+");

        if (words.length != 3) {
            return;
        }

        outputKey.set(words[0], words[1], words[2], probability.get());
        context.write(outputKey, NullWritable.get());
    }
}
