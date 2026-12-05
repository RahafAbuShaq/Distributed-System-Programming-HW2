package dsp.hw2.stripes;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.UUID;

import software.amazon.awssdk.core.retry.RetryPolicy;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.emr.EmrClient;
import software.amazon.awssdk.services.emr.model.ActionOnFailure;
import software.amazon.awssdk.services.emr.model.InstanceGroupConfig;
import software.amazon.awssdk.services.emr.model.InstanceRoleType;
import software.amazon.awssdk.services.emr.model.RunJobFlowRequest;
import software.amazon.awssdk.services.s3.S3Client;

/*Starts an EMR cluster that runs StripesCountJob and terminates when it is done.
    StripesFullEmrLauncher <bucket-name> [agg|noagg] [core-instances] [sample-file]
Without a sample file the full 3-gram dataset is read (16 core instances by default).
With a sample file (a local text file in the n-gram row format) it is uploaded and
read as text instead, for a cheap test run. Hadoop logs are kept under the run's prefix. */
public final class StripesFullEmrLauncher {
    private static final String INPUT =
            "s3://datasets.elasticmapreduce/ngrams/books/20090715/eng-us-all/3gram/data";
    private static final int REDUCERS_PER_CORE_INSTANCE = 4;

    public static void main(String[] args) throws IOException {
        if (args.length < 1 || args.length > 4 || args[0].trim().isEmpty() || args[0].contains("/")) {
            throw new IllegalArgumentException(
                    "Usage: StripesFullEmrLauncher <bucket-name> [agg|noagg] [core-instances] [sample-file]");
        }
        String bucket = args[0];
        String aggregation = args.length >= 2 ? args[1] : "agg";
        if (!"agg".equals(aggregation) && !"noagg".equals(aggregation)) {
            throw new IllegalArgumentException("Local aggregation must be agg or noagg");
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

        String prefix = "hw2/stripes-" + (sample == null ? "full" : "sample") + "-" + aggregation
                + "/" + UUID.randomUUID() + "/";
        String jarKey = prefix + "jar/demo-1.0-SNAPSHOT.jar";
        String stopwordsKey = prefix + "stopwords/eng-stopwords.txt";
        String sampleKey = prefix + "input/" + (sample == null ? "" : sample.getFileName());
        String s3Root = "s3://" + bucket + "/";
        String input = sample == null ? INPUT : s3Root + sampleKey;
        String inputFormat = sample == null ? "sequence" : "text";
        String output = s3Root + prefix + "output";
        String reducers = String.valueOf(coreInstances * REDUCERS_PER_CORE_INSTANCE);

        RunJobFlowRequest request = RunJobFlowRequest.builder()
                .name("HW2 stripes " + (sample == null ? "full dataset" : "sample") + " " + aggregation)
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
                .steps(step -> step.name("StripesCountJob " + aggregation)
                        .actionOnFailure(ActionOnFailure.TERMINATE_CLUSTER)
                        .hadoopJarStep(config -> config.jar(s3Root + jarKey)
                                .mainClass(StripesCountJob.class.getName())
                                .args(input, output, s3Root + stopwordsKey, inputFormat, aggregation, reducers)))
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
            System.out.println("S3 final output: " + output + "-final");
            System.out.println("S3 statistics: " + output + "-stats/stripes-" + aggregation + ".tsv");
            System.out.println("S3 Hadoop logs: " + s3Root + prefix + "logs/");
        }
    }

    private static InstanceGroupConfig instanceGroup(InstanceRoleType role, int count) {
        return InstanceGroupConfig.builder().instanceRole(role)
                .instanceType("m5.xlarge").instanceCount(count).build();
    }
}
