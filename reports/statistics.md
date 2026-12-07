# Statistics

Statistics of the full run on the English 3-gram corpus, for pairs and stripes, with and without
local aggregation. All numbers are Hadoop counters taken from the step logs.

- **Records:** key-value records sent from the mappers to the reducers (`Reduce input records`).
  When a combiner runs, this is the count after the combiner.
- **Size:** bytes sent to the reducers (`Reduce shuffle bytes`). EMR compresses the map output
  with Snappy, so this is the compressed size. 1 MB = 10^6 bytes.
- **Keys:** number of different keys (`Reduce input groups`). In job 3 the key is `r`.

Each implementation has 4 jobs:
1. count the trigrams;
2. compute the statistics per r;
3. join each trigram with the statistics of its r;
4. sort.

## Pairs

| Job | Records (no agg) | Size (no agg) | Records (agg) | Size (agg) | Keys |
|---|---:|---:|---:|---:|---:|
| 1. Count | 1,629,215,274 | 7,111.9 MB | 34,818,651 | 707.1 MB | 34,818,404 |
| 2. Statistics | 69,630,412 | 377.2 MB | 298,270 | 4.6 MB | 49,099 |
| 3. Join | 34,867,503 | 718.0 MB | 34,867,503 | 718.0 MB | 69,472 |
| 4. Sort | 34,792,860 | 444.5 MB | 34,792,860 | 444.5 MB | 34,792,860 |
| **Total** | **1,768,506,049** | **8,651.5 MB** | **104,777,284** | **1,874.2 MB** | **69,729,835** |

## Stripes

| Job | Records (no agg) | Size (no agg) | Records (agg) | Size (agg) | Keys |
|---|---:|---:|---:|---:|---:|
| 1. Count | 1,629,215,274 | 7,328.1 MB | 25,715,623 | 752.6 MB | 9,962,078 |
| 2. Statistics | 68,736,828 | 372.8 MB | 297,029 | 4.6 MB | 49,099 |
| 3. Join | 34,867,503 | 697.3 MB | 34,867,503 | 697.3 MB | 69,472 |
| 4. Sort | 34,792,860 | 485.2 MB | 19,984,100 | 443.3 MB | 9,959,165 |
| **Total** | **1,767,612,465** | **8,883.4 MB** | **80,864,255** | **1,897.7 MB** | **20,039,814** |

The number of keys is the same with and without local aggregation.

## Comparison

| Implementation | Local aggregation | Records | Size | Keys |
|---|---|---:|---:|---:|
| Pairs | No | 1,768,506,049 | 8,651.5 MB | 69,729,835 |
| Pairs | Yes | 104,777,284 | 1,874.2 MB | 69,729,835 |
| Stripes | No | 1,767,612,465 | 8,883.4 MB | 20,039,814 |
| Stripes | Yes | 80,864,255 | 1,897.7 MB | 20,039,814 |

- **Local aggregation** sends about 95% fewer records and about 78% fewer bytes. Almost all of the
  saving is in jobs 1 and 2:
  - In job 1 the corpus has one row per trigram per year, so many records share a key.
  - In job 2 there are only 49,099 values of r.
- **Job 3 cannot use a combiner.** Every trigram must reach the reducer of its r. In job 4 of
  pairs every key is different, so there is nothing to combine.
- **Stripes have about 3.5 times fewer keys than pairs** in jobs 1 and 4, and send the fewest
  records with local aggregation.
- **Stripes do not send fewer bytes.** Each stripe record is larger.
- **Skipped trigrams.** In job 3, 25,544 trigrams were skipped because N_r^0 + N_r^1 = 0, as
  instructed in the course forum.

## Source

**Clusters.**
- Pairs and stripes with local aggregation ran on EMR cluster `j-03382961C0WL6GA08EA9`.
- Pairs and stripes without local aggregation ran on cluster `j-0215288D40X64V33C0R`.

Both clusters used the same jar and the same input, with `emr-6.15.0`, `m5.xlarge` instances and
28 reducers (1 in job 4).

**Files.** Each run also saved its counters in `output-stats/<implementation>-<agg|noagg>.tsv`.
They are equal to the values in the step logs.
