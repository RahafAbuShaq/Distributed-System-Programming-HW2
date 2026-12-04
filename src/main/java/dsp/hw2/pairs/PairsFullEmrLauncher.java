package dsp.hw2.pairs;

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

public final class PairsFullEmrLauncher {
    private static final String INPUT =
            "s3://datasets.elasticmapreduce/ngrams/books/20090715/eng-us-all/3gram/data";

    public static void main(String[] args) throws IOException {
        if (args.length != 1 || args[0].trim().isEmpty() || args[0].contains("/")) {
            throw new IllegalArgumentException("Usage: PairsFullEmrLauncher <bucket-name>");
        }
        String bucket = args[0];
        Path jar = Paths.get("target/demo-1.0-SNAPSHOT.jar");
        Path stopwords = Paths.get("eng-stopwords.txt");
        if (!Files.isRegularFile(jar) || !Files.isRegularFile(stopwords)) {
            throw new IOException("Missing target/demo-1.0-SNAPSHOT.jar or eng-stopwords.txt");
        }

        String prefix = "hw2/pairs-full/" + UUID.randomUUID() + "/";
        String jarKey = prefix + "jar/demo-1.0-SNAPSHOT.jar";
        String stopwordsKey = prefix + "stopwords/eng-stopwords.txt";
        String s3Root = "s3://" + bucket + "/";
        String output = s3Root + prefix + "output";
        RunJobFlowRequest request = RunJobFlowRequest.builder()
                .name("HW2 pairs full dataset")
                .releaseLabel("emr-6.15.0")
                .applications(app -> app.name("Hadoop"))
                .serviceRole("EMR_DefaultRole")
                .jobFlowRole("EMR_EC2_DefaultRole")
                .instances(config -> config.instanceGroups(
                                instanceGroup(InstanceRoleType.MASTER, 1),
                                instanceGroup(InstanceRoleType.CORE, 16))
                        .keepJobFlowAliveWhenNoSteps(false)
                        .terminationProtected(false))
                .steps(step -> step.name("PairsCountJob full dataset")
                        .actionOnFailure(ActionOnFailure.TERMINATE_CLUSTER)
                        .hadoopJarStep(config -> config.jar(s3Root + jarKey)
                                .mainClass(PairsCountJob.class.getName())
                                .args(INPUT, output, s3Root + stopwordsKey, "sequence")))
                .build();

        try (S3Client s3 = S3Client.builder().region(Region.US_EAST_1).build();
             EmrClient emr = EmrClient.builder()
                     .region(Region.US_EAST_1)
                     .overrideConfiguration(config -> config.retryPolicy(RetryPolicy.none()))
                     .build()) {
            s3.putObject(upload -> upload.bucket(bucket).key(jarKey), jar);
            s3.putObject(upload -> upload.bucket(bucket).key(stopwordsKey), stopwords);
            System.out.println("EMR cluster: " + emr.runJobFlow(request).jobFlowId());
            System.out.println("S3 final output: " + output + "-final");
        }
    }

    private static InstanceGroupConfig instanceGroup(InstanceRoleType role, int count) {
        return InstanceGroupConfig.builder().instanceRole(role)
                .instanceType("m5.xlarge").instanceCount(count).build();
    }
}
