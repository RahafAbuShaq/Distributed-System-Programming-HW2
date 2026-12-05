package dsp.hw2.stripes;

import java.io.IOException;

import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Mapper;

import dsp.hw2.NgramRecord;
import dsp.hw2.PartAssigner;
import dsp.hw2.StopWords;

/*Job 1 mapper: parses a row, skips it if it contains a stop word, assigns it to a part,
and emits the prefix (w1, w2) with a stripe holding the single next word w3 and its count.
Stripes of the same prefix are merged later by the combiner and the reducer. */
public class StripesCountMapper extends Mapper<Object, Text, PrefixKey, CountStripe> {

    private static final String STOPWORDS_PATH = "hw2.stopwords.path";

    private final PrefixKey outputPrefix = new PrefixKey();
    private final CountStripe outputStripe = new CountStripe();
    private StopWords stopWords;

    public enum Counters {
        N_TOTAL
    }

    @Override
    protected void setup(Context context) throws IOException {
        String path = context.getConfiguration().get(STOPWORDS_PATH);

        if (path == null) {
            throw new IOException("Stop-word file path was not configured");
        }

        stopWords = StopWords.load(context.getConfiguration(), path);
    }

    @Override
    protected void map(Object key, Text value, Context context)
            throws IOException, InterruptedException {

        NgramRecord record = NgramRecord.parse(value.toString());

        if (record == null || stopWords.containsAny(record)) {
            return;
        }

        int part = PartAssigner.partOf(record);

        outputPrefix.set(record.w1, record.w2);
        outputStripe.clear();
        outputStripe.add(record.w3,
                part == 0 ? record.count : 0,
                part == 1 ? record.count : 0);

        context.write(outputPrefix, outputStripe);
        context.getCounter(Counters.N_TOTAL).increment(record.count);
    }
}
