<!--
SPDX-License-Identifier: Apache-2.0
SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements
-->

# TPC-H SF1000: Spark, Comet and Comet Unplugged

Measured on 2026-12-19. These queries are derived from TPC-H, and the results are not comparable
with published TPC-H results.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="tpch-sf1000-memory-dark.svg">
  <img alt="Bar chart of memory held by each executor. Average: Spark 54.0 GiB, Spark with Comet 15.4, Unplugged staged 5.8, Unplugged pipelined 4.3. Peak: Spark 59.0 GiB, Spark with Comet 30.2, Unplugged staged 33.6, Unplugged pipelined 11.9" src="tpch-sf1000-memory.svg">
</picture>

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="tpch-sf1000-time-dark.svg">
  <img alt="Bar chart of the time to run all 22 queries: Spark 61 minutes, Spark with Comet 51, Comet Unplugged 29 in both modes" src="tpch-sf1000-time.svg">
</picture>

| | Spark | Spark + Comet | Unplugged, staged | Unplugged, pipelined |
|---|---:|---:|---:|---:|
| Average memory per executor (GiB) | 54.0 | 15.4 | 5.8 | 4.3 |
| Peak memory of an executor (GiB) | 59.0 | 30.2 | 33.6 | 11.9 |
| Total time (s) | 3,658 | 3,050 | 1,742 | 1,750 |
| Executor CPU time (s) | 107,539 | 44,864 | 23,901 | 27,774 |

Every engine ran all 22 queries, and their row counts match. The answers themselves were not
compared at this scale.

Staged is Ballista's default mode, and [pipelined](../user-guide/pipelined-execution.md) streams
data between stages without writing it to disk.

## Reading the results

- **Memory is what each executor held, not the least it needs.** It is the container's anonymous
  memory, sampled about once a second. Spark's mostly reflects its 56 GiB heap: the JVM keeps heap
  it has used. Comet also keeps memory between queries. No engine was rerun with less memory to
  find out how little it can work with.
- **Staged's peak comes from q18.** In every other query it stayed under 15 GiB, and its peak was
  below Comet's. Pipelined's peak was below Comet's in every query.
- **Unplugged is not faster everywhere.** Comet was faster than staged on q3, q5, q10, q13, q20 and
  q22, and faster than pipelined on q3, q5, q10 and q18.
- **Comet is slowed by q21**, which took 923 s, 30% of its total. One setting avoids most of that: see
  [Comet and q21](#comet-and-q21).
- **Comet shuffled with lz4**, its default, while Spark and Ballista used zstd. That sends more data
  over this cluster's slow network, so Comet's times here are worse than they would be with zstd.
- **Pipelined needs a fix that Ballista 56.0.0 does not have**
  ([apache/datafusion-ballista#3088](https://github.com/apache/datafusion-ballista/pull/3088)).
  Without it, q10 failed and q22 took 2,462 s on this data. Files that do not store strings as
  `Utf8View` are not affected. Staged ran on the released Ballista.

## Comet and q21

q21 joins `lineitem` to itself with the extra condition that the suppliers differ. Comet runs this as
a sort-merge join with a join filter, which is slow on this query. DataFusion has an open issue for a
known cause, [apache/datafusion#25923](https://github.com/apache/datafusion/issues/25923), but that
may not explain all of it.

This setting makes Comet leave sort-merge joins that have a join filter to Spark. Comet still runs the
rest of the query:

```
spark.comet.exec.sortMergeJoinWithJoinFilter.enabled=false
```

| q21 | Seconds |
|---|---:|
| Spark | 324.9 |
| Spark + Comet, default | 922.9 |
| Spark + Comet, setting turned off (1 run) | 243 |

The charts and the other tables on this page use Comet's default. The setting was only tested on q21.

## Setup

| | |
|---|---|
| Cluster | 2 nodes on Kubernetes, 2.5 Gb/s network, 1 executor per node |
| Executor | 16 CPUs, 64 GiB |
| Data | SF1000 Parquet, a full copy on each node's local disk |
| Runs | 2 per query. Times are the mean, and peaks are the larger run's |
| Spark | 4.1.3, 56 GiB heap and 8 GiB overhead |
| Comet | main at `3f670ac1e6`, with Spark 4.1. 16 GiB heap, 40 GiB off-heap and 8 GiB overhead |
| Comet Unplugged | `f1f9930`, Ballista 56.0.0. A memory pool of 70% of the container |
| Native builds | Comet and Unplugged: `x86-64-v3`, thin LTO, 1 codegen unit, jemalloc |

Settings were the same for all queries, and no engine was tuned for a query. The runs used Ballista's
[cluster benchmark harness](https://github.com/apache/datafusion-ballista/tree/main/benchmarks/cluster).

## Seconds per query

| Query | Spark | Spark + Comet | Unplugged, staged | Unplugged, pipelined |
|---|---:|---:|---:|---:|
| q1 | 642.1 | 30.4 | 19.8 | 18.3 |
| q2 | 55.5 | 39.3 | 16.6 | 13.8 |
| q3 | 114.5 | 102.6 | 171.4 | 129.2 |
| q4 | 80.7 | 29.5 | 15.6 | 11.6 |
| q5 | 237.9 | 222.7 | 402.3 | 300.2 |
| q6 | 26.3 | 8.9 | 6.5 | 4.7 |
| q7 | 127.1 | 129.6 | 52.6 | 36.2 |
| q8 | 258.9 | 303.7 | 34.5 | 117.6 |
| q9 | 339.5 | 400.2 | 128.7 | 209.7 |
| q10 | 99.7 | 90.7 | 115.9 | 134.7 |
| q11 | 40.1 | 39.2 | 3.3 | 2.8 |
| q12 | 61.8 | 41.6 | 19.2 | 23.0 |
| q13 | 77.9 | 31.2 | 38.7 | 30.0 |
| q14 | 43.5 | 25.5 | 18.0 | 13.2 |
| q15 | 107.5 | 43.6 | 18.3 | 28.9 |
| q16 | 26.1 | 16.3 | 10.8 | 7.4 |
| q17 | 476.3 | 300.4 | 170.2 | 141.2 |
| q18 | 360.8 | 182.8 | 148.8 | 249.6 |
| q19 | 50.0 | 23.8 | 15.6 | 12.9 |
| q20 | 69.6 | 50.8 | 51.6 | 44.3 |
| q21 | 324.9 | 922.9 | 261.6 | 208.9 |
| q22 | 37.6 | 14.6 | 21.6 | 12.2 |
| **Total** | **3,658.4** | **3,050.4** | **1,741.7** | **1,750.2** |

## Peak memory per query

GiB, for the executor that used more.

| Query | Spark | Spark + Comet | Unplugged, staged | Unplugged, pipelined |
|---|---:|---:|---:|---:|
| q1 | 36.5 | 4.7 | 0.6 | 0.6 |
| q2 | 50.6 | 11.8 | 5.8 | 7.5 |
| q3 | 50.8 | 15.3 | 8.7 | 11.9 |
| q4 | 58.4 | 15.6 | 5.8 | 5.0 |
| q5 | 58.4 | 23.2 | 9.7 | 9.0 |
| q6 | 58.4 | 14.8 | 1.6 | 1.5 |
| q7 | 58.4 | 16.5 | 11.9 | 10.5 |
| q8 | 58.5 | 30.2 | 5.5 | 6.4 |
| q9 | 58.5 | 29.7 | 14.5 | 10.5 |
| q10 | 58.5 | 17.5 | 8.4 | 11.5 |
| q11 | 58.5 | 16.3 | 3.8 | 9.6 |
| q12 | 58.5 | 14.8 | 7.1 | 4.0 |
| q13 | 58.5 | 13.6 | 7.2 | 6.4 |
| q14 | 58.5 | 15.1 | 7.6 | 5.2 |
| q15 | 58.6 | 13.6 | 6.2 | 5.2 |
| q16 | 58.5 | 15.7 | 7.8 | 8.6 |
| q17 | 59.0 | 16.6 | 9.6 | 8.6 |
| q18 | 59.0 | 19.9 | 33.6 | 10.1 |
| q19 | 58.5 | 16.9 | 6.0 | 1.1 |
| q20 | 58.6 | 16.9 | 10.6 | 10.4 |
| q21 | 58.6 | 20.8 | 10.7 | 7.3 |
| q22 | 58.6 | 14.0 | 10.5 | 3.4 |
