package dsp.hw2;

import java.io.IOException;
import java.io.OutputStreamWriter;
import java.io.Writer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.mapreduce.Counters;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.TaskCounter;

/*Collects the counters needed for the statistics report from every job of a run
and writes them to a "job TAB counter TAB value" file:
 - records sent from the mappers to the reducers: REDUCE_INPUT_RECORDS
   (MAP_OUTPUT_RECORDS is before the combiner, COMBINE_OUTPUT_RECORDS after it)
 - their size: MAP_OUTPUT_BYTES (serialized, before the combiner) and
   MAP_OUTPUT_MATERIALIZED_BYTES / REDUCE_SHUFFLE_BYTES (what was actually shuffled)
 - number of different keys: REDUCE_INPUT_GROUPS */
public class JobStats {

    private static final TaskCounter[] SHUFFLE_COUNTERS = {
        TaskCounter.MAP_OUTPUT_RECORDS,
        TaskCounter.COMBINE_INPUT_RECORDS,
        TaskCounter.COMBINE_OUTPUT_RECORDS,
        TaskCounter.REDUCE_INPUT_RECORDS,
        TaskCounter.MAP_OUTPUT_BYTES,
        TaskCounter.MAP_OUTPUT_MATERIALIZED_BYTES,
        TaskCounter.REDUCE_SHUFFLE_BYTES,
        TaskCounter.REDUCE_INPUT_GROUPS
    };

    private final List<String> lines = new ArrayList<>();

    public void add(String jobName, Job job) throws IOException {
        Counters counters = job.getCounters();
        for (TaskCounter counter : SHUFFLE_COUNTERS) {
            lines.add(jobName + "\t" + counter.name() + "\t" + counters.findCounter(counter).getValue());
        }
    }

    public void write(Path file, Configuration conf) throws IOException {
        FileSystem fileSystem = file.getFileSystem(conf);
        try (Writer writer = new OutputStreamWriter(fileSystem.create(file, true), StandardCharsets.UTF_8)) {
            writer.write("job\tcounter\tvalue\n");
            for (String line : lines) {
                writer.write(line + "\n");
                System.out.println(line);
            }
        }
    }
}
