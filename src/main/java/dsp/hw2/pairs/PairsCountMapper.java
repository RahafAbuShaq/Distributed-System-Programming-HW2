package dsp.hw2.pairs;

import java.io.IOException;

import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Mapper;

import dsp.hw2.NgramRecord;
import dsp.hw2.PartAssigner;
import dsp.hw2.PartCounts;
import dsp.hw2.StopWords;

/*For every input row, it will parse the trigram,
 skip it if it contains a stop word, assign it to a part, 
and emit the trigram with its part count. */
public class PairsCountMapper extends Mapper<Object, Text, Text, PartCounts> {

    /*Input key: LongWritable — Hadoop’s numeric key for the input record; this mapper doesn’t use it.
    Input value: Text — the row’s text.
    Output key: Text — the trigram, such as "blue sky today".
    Output value: PartCounts — the counts for Part 0 and Part 1.
     */
    private static final String STOPWORDS_PATH = "hw2.stopwords.path";

    private final Text outputTrigram = new Text();
    private final PartCounts outputCounts = new PartCounts();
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

        outputTrigram.set(record.ngram);
        outputCounts.set(
                part == 0 ? record.count : 0,
                part == 1 ? record.count : 0
        );

        context.write(outputTrigram, outputCounts);
        context.getCounter(Counters.N_TOTAL).increment(record.count);
    }
}
