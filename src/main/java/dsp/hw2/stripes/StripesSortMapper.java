package dsp.hw2.stripes;

import java.io.IOException;

import org.apache.hadoop.io.DoubleWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Mapper;

//Job 4 mapper: turns (w1 w2 w3, P) into the prefix (w1, w2) with the stripe {w3 -> P}.
public class StripesSortMapper extends Mapper<Text, DoubleWritable, PrefixKey, ProbStripe> {

    private final PrefixKey outputPrefix = new PrefixKey();
    private final ProbStripe outputStripe = new ProbStripe();

    @Override
    protected void map(Text trigram, DoubleWritable probability, Context context)
            throws IOException, InterruptedException {

        String[] words = trigram.toString().trim().split("\\s+");

        if (words.length != 3) {
            return;
        }

        outputPrefix.set(words[0], words[1]);
        outputStripe.clear();
        outputStripe.put(words[2], probability.get());
        context.write(outputPrefix, outputStripe);
    }
}
