package dsp.hw2.stripes;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.DoubleWritable;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.input.MultipleInputs;
import org.apache.hadoop.mapreduce.lib.input.SequenceFileInputFormat;
import org.apache.hadoop.mapreduce.lib.input.TextInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;
import org.apache.hadoop.mapreduce.lib.output.SequenceFileOutputFormat;
import org.apache.hadoop.mapreduce.lib.output.TextOutputFormat;

import dsp.hw2.JobStats;
import dsp.hw2.JoinKey;
import dsp.hw2.JoinValue;
import dsp.hw2.RStats;
import dsp.hw2.pairs.PairsRStatsReducer;
import dsp.hw2.pairs.ProbabilityJoinReducer;
import dsp.hw2.pairs.StatsJoinMapper;

/*Runs the stripes implementation as four jobs:
    1. count:  prefix (w1, w2) -> Hsum {w3 -> (count0, count1)}; N is taken from a counter
    2. rstats: N_r^0, T_r^01, N_r^1, T_r^10 for every count r
    3. join:   every trigram meets the statistics of its r and gets its probability
    4. sort:   prefix (w1, w2) -> Hsum {w3 -> P}, written sorted by w1 w2 and P descending
Jobs 2 and 3 reuse the statistics reducer, the statistics side of the join and the
probability reducer of the pairs implementation, since they are keyed by r in both. */
public class StripesCountJob {

    private static final String STOPWORDS_PATH = "hw2.stopwords.path";
    private static final String N_TOTAL = "hw2.n.total";
    private static final String LOCAL_AGGREGATION = "hw2.local.aggregation";

    public static void main(String[] args) throws Exception {
        if (args.length < 3 || args.length > 6) {
            throw new IllegalArgumentException(
                    "Usage: StripesCountJob <input> <output> <stopwords> [text|sequence] [agg|noagg] [reducers]");
        }
        String inputFormat = args.length >= 4 ? args[3] : "text";
        if (!"text".equals(inputFormat) && !"sequence".equals(inputFormat)) {
            throw new IllegalArgumentException("Input format must be text or sequence");
        }
        String aggregation = args.length >= 5 ? args[4] : "agg";
        if (!"agg".equals(aggregation) && !"noagg".equals(aggregation)) {
            throw new IllegalArgumentException("Local aggregation must be agg or noagg");
        }
        boolean localAggregation = "agg".equals(aggregation);
        int reducers = args.length == 6 ? Integer.parseInt(args[5]) : 4;

        String output = args[1];
        Configuration conf = new Configuration();
        conf.set(STOPWORDS_PATH, args[2]);
        conf.setBoolean(LOCAL_AGGREGATION, localAggregation);
        JobStats stats = new JobStats();

        // Job 1: count, one Hsum stripe per prefix
        Job countJob = Job.getInstance(conf, "stripes-count");
        countJob.setJarByClass(StripesCountJob.class);
        countJob.setInputFormatClass("sequence".equals(inputFormat)
                ? SequenceFileInputFormat.class : TextInputFormat.class);
        countJob.setMapperClass(StripesCountMapper.class);
        if (localAggregation) {
            countJob.setCombinerClass(StripesCountReducer.class);
        }
        countJob.setReducerClass(StripesCountReducer.class);
        countJob.setNumReduceTasks(reducers);

        countJob.setOutputKeyClass(PrefixKey.class);
        countJob.setOutputValueClass(CountStripe.class);
        countJob.setOutputFormatClass(SequenceFileOutputFormat.class);

        FileInputFormat.addInputPath(countJob, new Path(args[0]));
        FileOutputFormat.setOutputPath(countJob, new Path(output));

        if (!countJob.waitForCompletion(true)) {
            throw new Exception("Job 1 (stripes count) failed");
        }
        stats.add("1-count", countJob);

        long totalInstances = countJob.getCounters()
                .findCounter(StripesCountMapper.Counters.N_TOTAL)
                .getValue();
        System.out.println("N = " + totalInstances);
        conf.setLong(N_TOTAL, totalInstances);

        // Job 2: statistics for each count r
        Job statsJob = Job.getInstance(conf, "stripes-rstats");
        statsJob.setJarByClass(StripesCountJob.class);
        statsJob.setInputFormatClass(SequenceFileInputFormat.class);

        statsJob.setMapperClass(StripesRStatsMapper.class);
        if (localAggregation) {
            statsJob.setCombinerClass(PairsRStatsReducer.class);
        }
        statsJob.setReducerClass(PairsRStatsReducer.class);
        statsJob.setNumReduceTasks(reducers);

        statsJob.setOutputKeyClass(LongWritable.class);
        statsJob.setOutputValueClass(RStats.class);
        statsJob.setOutputFormatClass(SequenceFileOutputFormat.class);

        FileInputFormat.addInputPath(statsJob, new Path(output));
        FileOutputFormat.setOutputPath(statsJob, new Path(output + "-rstats"));

        if (!statsJob.waitForCompletion(true)) {
            throw new Exception("Job 2 (stripes stats) failed");
        }
        stats.add("2-rstats", statsJob);

        // Job 3: join the statistics of r with the trigrams whose count is r
        Job joinJob = Job.getInstance(conf, "stripes-join");
        joinJob.setJarByClass(StripesCountJob.class);

        MultipleInputs.addInputPath(
                joinJob, new Path(output + "-rstats"),
                SequenceFileInputFormat.class, StatsJoinMapper.class);

        MultipleInputs.addInputPath(
                joinJob, new Path(output),
                SequenceFileInputFormat.class, StripesJoinMapper.class);

        joinJob.setMapOutputKeyClass(JoinKey.class);
        joinJob.setMapOutputValueClass(JoinValue.class);
        joinJob.setPartitionerClass(JoinKey.ByRPartitioner.class);
        joinJob.setSortComparatorClass(JoinKey.SortComparator.class);
        joinJob.setGroupingComparatorClass(JoinKey.GroupingComparator.class);
        joinJob.setReducerClass(ProbabilityJoinReducer.class);
        joinJob.setNumReduceTasks(reducers);

        joinJob.setOutputKeyClass(Text.class);
        joinJob.setOutputValueClass(DoubleWritable.class);
        joinJob.setOutputFormatClass(SequenceFileOutputFormat.class);
        FileOutputFormat.setOutputPath(joinJob, new Path(output + "-join"));

        if (!joinJob.waitForCompletion(true)) {
            throw new Exception("Job 3 (stripes join) failed");
        }
        stats.add("3-join", joinJob);

        // Job 4: group by prefix, sort each Hsum by probability and write the final output
        Job sortJob = Job.getInstance(conf, "stripes-sort");
        sortJob.setJarByClass(StripesCountJob.class);
        sortJob.setInputFormatClass(SequenceFileInputFormat.class);
        FileInputFormat.addInputPath(sortJob, new Path(output + "-join"));

        sortJob.setMapperClass(StripesSortMapper.class);
        if (localAggregation) {
            sortJob.setCombinerClass(StripesSortCombiner.class);
        }
        sortJob.setReducerClass(StripesSortReducer.class);
        sortJob.setMapOutputKeyClass(PrefixKey.class);
        sortJob.setMapOutputValueClass(ProbStripe.class);

        // One reducer gives a globally sorted result, as in the pairs implementation.
        sortJob.setNumReduceTasks(1);

        sortJob.setOutputKeyClass(Text.class);
        sortJob.setOutputValueClass(DoubleWritable.class);
        sortJob.setOutputFormatClass(TextOutputFormat.class);
        FileOutputFormat.setOutputPath(sortJob, new Path(output + "-final"));

        if (!sortJob.waitForCompletion(true)) {
            throw new Exception("Job 4 (stripes sort) failed");
        }
        stats.add("4-sort", sortJob);

        stats.write(new Path(output + "-stats/stripes-" + aggregation + ".tsv"), conf);
    }
}
