package dsp.hw2.pairs;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.DoubleWritable;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.NullWritable;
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
import dsp.hw2.PartCounts;
import dsp.hw2.RStats;
import dsp.hw2.SortKey;

/*The mapper processes rows; the reducer combines counts. 
This driver configures the job so Hadoop can run those classes. */
public class PairsCountJob {

    public static void main(String[] args) throws Exception {
        if (args.length < 3 || args.length > 6) {
            throw new IllegalArgumentException(
                    "Usage: PairsCountJob <input> <output> <stopwords> [text|sequence] [agg|noagg] [reducers]");
        }
        String inputFormat = args.length >= 4 ? args[3] : "text";
        if (!"text".equals(inputFormat) && !"sequence".equals(inputFormat)) {
            throw new IllegalArgumentException("Input format must be text or sequence");
        }
        // agg runs the combiners of jobs 1 and 2, noagg sends every map output record to the reducers
        String aggregation = args.length >= 5 ? args[4] : "agg";
        if (!"agg".equals(aggregation) && !"noagg".equals(aggregation)) {
            throw new IllegalArgumentException("Local aggregation must be agg or noagg");
        }
        boolean localAggregation = "agg".equals(aggregation);
        // number of reducers for jobs 1-3; when not given, jobs 1 and 2 keep the cluster default and job 3 uses 4
        Integer reducers = args.length == 6 ? Integer.valueOf(args[5]) : null;
        JobStats stats = new JobStats();

        Configuration conf = new Configuration();

        //for testing:
        // conf.set("mapreduce.framework.name", "local");
        // conf.set("fs.defaultFS", "file:///");
        //----------------------------------------
        conf.set("hw2.stopwords.path", args[2]);
        Job job = Job.getInstance(conf, "pairs-count");
        job.setJarByClass(PairsCountJob.class);

        //for testig:
        //job.setInputFormatClass(TextInputFormat.class);
        job.setInputFormatClass("sequence".equals(inputFormat)
                ? SequenceFileInputFormat.class : TextInputFormat.class);
        job.setMapperClass(PairsCountMapper.class);
        if (localAggregation) {
            job.setCombinerClass(PairsCountReducer.class);
        }
        job.setReducerClass(PairsCountReducer.class);
        if (reducers != null) {
            job.setNumReduceTasks(reducers);
        }

        job.setMapOutputKeyClass(Text.class);
        job.setMapOutputValueClass(PartCounts.class);
        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(PartCounts.class);

        job.setOutputFormatClass(SequenceFileOutputFormat.class);

        FileInputFormat.addInputPath(job, new Path(args[0]));
        FileOutputFormat.setOutputPath(job, new Path(args[1]));

        // System.exit(job.waitForCompletion(true) ? 0 : 1);
        if (!job.waitForCompletion(true)) {
            throw new Exception("Job 1 (pairs count) failed");
        }
        stats.add("1-count", job);
        long totalInstances = job.getCounters()
                .findCounter(PairsCountMapper.Counters.N_TOTAL)
                .getValue();

        conf.setLong("hw2.n.total", totalInstances);

        //The original job writes its output to args[1];
        // this second job reads that directory and writes statistics to a new directory ending in -rstats
        // Job 2: sum statistics for each count key
        Job statsJob = Job.getInstance(conf, "pairs-rstats");
        statsJob.setJarByClass(PairsCountJob.class);
        statsJob.setInputFormatClass(SequenceFileInputFormat.class);

        statsJob.setMapperClass(PairsRStatsMapper.class);
        if (localAggregation) {
            statsJob.setCombinerClass(PairsRStatsReducer.class);
        }
        statsJob.setReducerClass(PairsRStatsReducer.class);
        if (reducers != null) {
            statsJob.setNumReduceTasks(reducers);
        }

        statsJob.setMapOutputKeyClass(LongWritable.class);
        statsJob.setMapOutputValueClass(RStats.class);
        statsJob.setOutputKeyClass(LongWritable.class);
        statsJob.setOutputValueClass(RStats.class);
        statsJob.setOutputFormatClass(SequenceFileOutputFormat.class);

        FileInputFormat.addInputPath(statsJob, new Path(args[1]));
        FileOutputFormat.setOutputPath(statsJob, new Path(args[1] + "-rstats"));

        if (!statsJob.waitForCompletion(true)) {
            throw new Exception("Job 2 (stats) failed");
        }
        stats.add("2-rstats", statsJob);

        //for job 3:
        Job joinJob = Job.getInstance(conf, "pairs-join");
        joinJob.setJarByClass(PairsCountJob.class);

        MultipleInputs.addInputPath(
                joinJob, new Path(args[1] + "-rstats"),
                SequenceFileInputFormat.class, StatsJoinMapper.class);

        MultipleInputs.addInputPath(
                joinJob, new Path(args[1]),
                SequenceFileInputFormat.class, TrigramJoinMapper.class);

        joinJob.setMapOutputKeyClass(JoinKey.class);
        joinJob.setMapOutputValueClass(JoinValue.class);
        joinJob.setPartitionerClass(JoinKey.ByRPartitioner.class);
        joinJob.setSortComparatorClass(JoinKey.SortComparator.class);
        joinJob.setGroupingComparatorClass(JoinKey.GroupingComparator.class);
        joinJob.setReducerClass(ProbabilityJoinReducer.class);
        joinJob.setNumReduceTasks(reducers != null ? reducers : 4);

        joinJob.setOutputKeyClass(Text.class);
        joinJob.setOutputValueClass(DoubleWritable.class);
        joinJob.setOutputFormatClass(SequenceFileOutputFormat.class);
        FileOutputFormat.setOutputPath(joinJob, new Path(args[1] + "-join"));

        //System.exit(joinJob.waitForCompletion(true) ? 0 : 1);
        if (!joinJob.waitForCompletion(true)) {
            System.err.println("Job 3 (join) failure info: " + joinJob.getStatus().getFailureInfo());
            for (org.apache.hadoop.mapreduce.TaskType taskType : new org.apache.hadoop.mapreduce.TaskType[]{
                org.apache.hadoop.mapreduce.TaskType.MAP, org.apache.hadoop.mapreduce.TaskType.REDUCE
            }) {
                for (org.apache.hadoop.mapreduce.TaskReport report : joinJob.getTaskReports(taskType)) {
                    for (String diagnostic : report.getDiagnostics()) {
                        System.err.println(taskType + " " + report.getTaskId() + ": " + diagnostic);
                    }
                }
            }
            throw new Exception("Job 3 (join) failed");
        }
        stats.add("3-join", joinJob);

// Job 4: sort and write the final pairs output
        Job sortJob = Job.getInstance(conf, "pairs-sort");
        sortJob.setJarByClass(PairsCountJob.class);
        sortJob.setInputFormatClass(SequenceFileInputFormat.class);
        FileInputFormat.addInputPath(sortJob, new Path(args[1] + "-join"));

        sortJob.setMapperClass(PairsSortMapper.class);
        sortJob.setMapOutputKeyClass(SortKey.class);
        sortJob.setMapOutputValueClass(NullWritable.class);
        sortJob.setSortComparatorClass(SortKey.SortComparator.class);

// One reducer gives a globally sorted result for our first version.
        sortJob.setNumReduceTasks(1);

        sortJob.setOutputKeyClass(SortKey.class);
        sortJob.setOutputValueClass(NullWritable.class);
        sortJob.setOutputFormatClass(TextOutputFormat.class);
        FileOutputFormat.setOutputPath(sortJob, new Path(args[1] + "-final"));

        if (!sortJob.waitForCompletion(true)) {
            throw new Exception("Job 4 (sort) failed");
        }
        stats.add("4-sort", sortJob);

        stats.write(new Path(args[1] + "-stats/pairs-" + aggregation + ".tsv"), conf);

    }
}
