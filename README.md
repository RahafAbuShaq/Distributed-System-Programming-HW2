# HW2: Knowledge Base for Word Prediction

## Authors

| Name | Student ID |
|---|---|
| Rahaf Mrowat | [Student ID] |
| Nemr Dagash | [Student ID] |

## Overview

This project builds a trigram probability knowledge base from the Google Books English 3-gram corpus using Hadoop MapReduce on Amazon EMR. It implements the pairs and stripes approaches, with and without local aggregation.

The input dataset is:

`s3://datasets.elasticmapreduce/ngrams/books/20090715/eng-us-all/3gram/data`

English stop words are loaded from `eng-stopwords.txt`. Trigrams containing stop words are excluded from the counts.

The probability uses deleted estimation:

`P_del(w1...wn) = (T_r^01 + T_r^10) / (N * (N_r^0 + N_r^1))`, where `C(w1...wn) = r`.

The output is sorted by `(w1,w2)` ascending, then by probability descending. Trigrams with a zero denominator are skipped, following the course guidance.

## MapReduce steps

Each implementation runs four jobs:

1. Count trigram occurrences in the two corpus partitions.
2. Calculate deleted-estimation statistics for each count `r`.
3. Join trigrams with the statistics for their total count and calculate probabilities.
4. Sort and write the final output.

## Build and run

Requirements: Java 17, Maven, and an active AWS Learner Lab session with AWS credentials available to the AWS SDK.

Run these commands in PowerShell from the project root:

    mvn -DskipTests package

Run the full dataset with local aggregation:

    mvn org.codehaus.mojo:exec-maven-plugin:3.1.0:java "-Dexec.mainClass=dsp.hw2.PairsStripesFullEmrLauncher" "-Dexec.args=rahaf-dsp-hw2-2026 agg 7"

Run the full dataset without local aggregation:

    mvn org.codehaus.mojo:exec-maven-plugin:3.1.0:java "-Dexec.mainClass=dsp.hw2.PairsStripesFullEmrLauncher" "-Dexec.args=rahaf-dsp-hw2-2026 noagg 7"

The final argument specifies 7 core instances; EMR also creates 1 primary instance. Each run creates an EMR cluster and a unique S3 output folder. The launcher prints the cluster ID and S3 output paths.

## Output location

The output is stored in the AWS S3 bucket `rahaf-dsp-hw2-2026`.

[Open the HW2 output folder in Amazon S3](https://us-east-1.console.aws.amazon.com/s3/buckets/rahaf-dsp-hw2-2026?region=us-east-1&prefix=hw2/&tab=objects)

The aggregation run is stored under:

`s3://rahaf-dsp-hw2-2026/hw2/pairs-stripes-full-both/72368930-33de-46e2-97bc-3ec27f0d5779/`

The no-aggregation run is stored under:

`s3://rahaf-dsp-hw2-2026/hw2/pairs-stripes-full-noagg/cda93096-cc86-4da4-9027-eabf4c971053/`

The final output directories are:

- Pairs with aggregation: `s3://rahaf-dsp-hw2-2026/hw2/pairs-stripes-full-both/72368930-33de-46e2-97bc-3ec27f0d5779/pairs-agg/output-final/`
- Stripes with aggregation: `s3://rahaf-dsp-hw2-2026/hw2/pairs-stripes-full-both/72368930-33de-46e2-97bc-3ec27f0d5779/stripes-agg/output-final/`
- Pairs without aggregation: `s3://rahaf-dsp-hw2-2026/hw2/pairs-stripes-full-noagg/cda93096-cc86-4da4-9027-eabf4c971053/pairs-noagg/output-final/`
- Stripes without aggregation: `s3://rahaf-dsp-hw2-2026/hw2/pairs-stripes-full-noagg/cda93096-cc86-4da4-9027-eabf4c971053/stripes-noagg/output-final/`

Each pipeline directory contains five folders:

- `output/` contains Job 1's trigram counts.
- `output-rstats/` contains Job 2's statistics grouped by count `r`.
- `output-join/` contains Job 3's joined intermediate output.
- `output-final/` contains Job 4's final sorted trigram probabilities.
- `output-stats/` contains the Hadoop counter TSV file for the run.

## Reports

[`reports/statistics.md`](reports/statistics.md) compares Hadoop reducer records, shuffle sizes, and key groups for pairs and stripes, with and without local aggregation.

[`reports/analysis.md`](reports/analysis.md) presents the top five next words for 10 word pairs and discusses whether the results are reasonable.

## Submission contents

The submission ZIP contains all source files, this README, and both report files. JAR files are not required. The final outputs are available at the S3 locations listed above.
