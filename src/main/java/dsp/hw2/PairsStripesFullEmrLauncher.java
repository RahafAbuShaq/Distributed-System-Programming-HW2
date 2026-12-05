package dsp.hw2;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

import dsp.hw2.pairs.PairsCountJob;
import dsp.hw2.stripes.StripesCountJob;
import software.amazon.awssdk.core.retry.RetryPolicy;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.emr.EmrClient;
import software.amazon.awssdk.services.emr.model.ActionOnFailure;
import software.amazon.awssdk.services.emr.model.InstanceGroupConfig;
import software.amazon.awssdk.services.emr.model.InstanceRoleType;
import software.amazon.awssdk.services.emr.model.RunJobFlowRequest;
import software.amazon.awssdk.services.emr.model.StepConfig;
import software.amazon.awssdk.services.s3.S3Client;

/*Starts one EMR cluster that runs both implementations, one step after the other,
and terminates when the last step is done.
    PairsStripesFullEmrLauncher <bucket-name> [agg|noagg|both] [core-instances] [sample-file]
agg / noagg runs PairsCountJob and then StripesCountJob in that mode;
both runs the two of them with local aggregation and then the two of them without it.
Without a sample file the full 3-gram dataset is read (16 core instances by default).
With a sample file (a local text file in the n-gram row format) it is uploaded and
read as text instead, for a cheap test run.
A failed step does not cancel the next ones, so one implementation still finishes
if the other fails. Every step writes under its own folder, and Hadoop logs are kept
under the run's prefix. */
public final class PairsStripesFullEmrLauncher {
    private static final String INPUT =
            "s3://datasets.elasticmapreduce/ngrams/books/20090715/eng-us-all/3gram/data";
    private static final int REDUCERS_PER_CORE_INSTANCE = 4;

    public static void main(String[] args) throws IOException {
        if (args.length < 1 || args.length > 4 || args[0].trim().isEmpty() || args[0].contains("/")) {
            throw new IllegalArgumentException(
                    "Usage: PairsStripesFullEmrLauncher <bucket-name> [agg|noagg|both] [core-instances] [sample-file]");
        }
        String bucket = args[0];
        String mode = args.length >= 2 ? args[1] : "agg";
        if (!"agg".equals(mode) && !"noagg".equals(mode) && !"both".equals(mode)) {
            throw new IllegalArgumentException("Mode must be agg, noagg or both");
        }
        int coreInstances = args.length >= 3 ? Integer.parseInt(args[2]) : 16;
        Path sample = args.length == 4 ? Paths.get(args[3]) : null;

        Path jar = Paths.get("target/demo-1.0-SNAPSHOT.jar");
        Path stopwords = Paths.get("eng-stopwords.txt");
        if (!Files.isRegularFile(jar) || !Files.isRegularFile(stopwords)) {
            throw new IOException("Missing target/demo-1.0-SNAPSHOT.jar or eng-stopwords.txt");
        }
        if (sample != null && !Files.isRegularFile(sample)) {
            throw new IOException("Missing sample file " + sample);
        }

        String prefix = "hw2/pairs-stripes-" + (sample == null ? "full" : "sample") + "-" + mode
                + "/" + UUID.randomUUID() + "/";
        String jarKey = prefix + "jar/demo-1.0-SNAPSHOT.jar";
        String stopwordsKey = prefix + "stopwords/eng-stopwords.txt";
        String sampleKey = prefix + "input/" + (sample == null ? "" : sample.getFileName());
        String s3Root = "s3://" + bucket + "/";
        String input = sample == null ? INPUT : s3Root + sampleKey;
        String inputFormat = sample == null ? "sequence" : "text";
        String reducers = String.valueOf(coreInstances * REDUCERS_PER_CORE_INSTANCE);

        List<String> aggregations = new ArrayList<>();
        if (!"noagg".equals(mode)) {
            aggregations.add("agg");
        }
        if (!"agg".equals(mode)) {
            aggregations.add("noagg");
        }

        List<StepConfig> steps = new ArrayList<>();
        List<String> outputs = new ArrayList<>();
        for (String aggregation : aggregations) {
            String pairsOutput = s3Root + prefix + "pairs-" + aggregation + "/output";
            String stripesOutput = s3Root + prefix + "stripes-" + aggregation + "/output";
            steps.add(step("PairsCountJob " + aggregation, PairsCountJob.class.getName(), s3Root + jarKey,
                    input, pairsOutput, s3Root + stopwordsKey, inputFormat, aggregation, reducers));
            steps.add(step("StripesCountJob " + aggregation, StripesCountJob.class.getName(), s3Root + jarKey,
                    input, stripesOutput, s3Root + stopwordsKey, inputFormat, aggregation, reducers));
            outputs.add("pairs " + aggregation + ":   " + pairsOutput + "-final   statistics: "
                    + pairsOutput + "-stats/pairs-" + aggregation + ".tsv");
            outputs.add("stripes " + aggregation + ": " + stripesOutput + "-final   statistics: "
                    + stripesOutput + "-stats/stripes-" + aggregation + ".tsv");
        }

        RunJobFlowRequest request = RunJobFlowRequest.builder()
                .name("HW2 pairs and stripes " + (sample == null ? "full dataset" : "sample") + " " + mode)
                .releaseLabel("emr-6.15.0")
                .applications(app -> app.name("Hadoop"))
                .serviceRole("EMR_DefaultRole")
                .jobFlowRole("EMR_EC2_DefaultRole")
                .logUri(s3Root + prefix + "logs/")
                .instances(config -> config.instanceGroups(
                                instanceGroup(InstanceRoleType.MASTER, 1),
                                instanceGroup(InstanceRoleType.CORE, coreInstances))
                        .keepJobFlowAliveWhenNoSteps(false)
                        .terminationProtected(false))
                .steps(steps)
                .build();

        try (S3Client s3 = S3Client.builder().region(Region.US_EAST_1).build();
             EmrClient emr = EmrClient.builder()
                     .region(Region.US_EAST_1)
                     .overrideConfiguration(config -> config.retryPolicy(RetryPolicy.none()))
                     .build()) {
            s3.putObject(upload -> upload.bucket(bucket).key(jarKey), jar);
            s3.putObject(upload -> upload.bucket(bucket).key(stopwordsKey), stopwords);
            if (sample != null) {
                s3.putObject(upload -> upload.bucket(bucket).key(sampleKey), sample);
            }
            System.out.println("EMR cluster: " + emr.runJobFlow(request).jobFlowId());
            for (String output : outputs) {
                System.out.println(output);
            }
            System.out.println("S3 Hadoop logs: " + s3Root + prefix + "logs/");
        }
    }

    private static StepConfig step(String name, String mainClass, String jarPath, String... stepArgs) {
        return StepConfig.builder().name(name)
                .actionOnFailure(ActionOnFailure.CONTINUE)
                .hadoopJarStep(config -> config.jar(jarPath).mainClass(mainClass).args(stepArgs))
                .build();
    }

    private static InstanceGroupConfig instanceGroup(InstanceRoleType role, int count) {
        return InstanceGroupConfig.builder().instanceRole(role)
                .instanceType("m5.xlarge").instanceCount(count).build();
    }
}
