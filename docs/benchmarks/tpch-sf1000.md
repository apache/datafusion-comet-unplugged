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
  <img alt="Bar chart of memory held by each executor. Average: Spark 54.0 GiB, Spark with Comet 16.2, Unplugged staged 5.8, Unplugged pipelined 4.3. Peak: Spark 59.0 GiB, Spark with Comet 34.3, Unplugged staged 33.6, Unplugged pipelined 11.9" src="tpch-sf1000-memory.svg">
</picture>

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="tpch-sf1000-time-dark.svg">
  <img alt="Bar chart of the time to run all 22 queries: Spark 61 minutes, Spark with Comet 32, Comet Unplugged 29 in both modes" src="tpch-sf1000-time.svg">
</picture>

| | Spark | Spark + Comet | Unplugged, staged | Unplugged, pipelined |
|---|---:|---:|---:|---:|
| Average memory per executor (GiB) | 54.0 | 16.2 | 5.8 | 4.3 |
| Peak memory of an executor (GiB) | 59.0 | 34.3 | 33.6 | 11.9 |
| Total time (s) | 3,658 | 1,918 | 1,742 | 1,750 |
| Executor CPU time (s) | 107,539 | 41,773 | 23,901 | 27,774 |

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
  below Comet's. Over the whole run the two peaks are about the same. Pipelined's peak was below
  Comet's in every query.
- **Unplugged is not faster everywhere.** Comet was faster than staged on q3, q5, q10, q13, q20, q21
  and q22, and faster than pipelined on q3, q5, q10, q13, q18, q20 and q21.
- **Comet ran with two settings changed from their defaults**, and both made it faster. See
  [Comet settings](#comet-settings).
- **Pipelined needs a fix that Ballista 56.0.0 does not have**
  ([apache/datafusion-ballista#3088](https://github.com/apache/datafusion-ballista/pull/3088)).
  Without it, q10 failed and q22 took 2,462 s on this data. Files that do not store strings as
  `Utf8View` are not affected. Staged ran on the released Ballista.

## Comet settings

```
spark.comet.shuffle.compression.codec=zstd
spark.comet.exec.sortMergeJoinWithJoinFilter.enabled=false
```

- **Shuffle compression:** Comet's default is lz4. Spark and Ballista used zstd here, so Comet did too.
  It matters on this cluster's slow network.
- **Sort-merge joins with a join filter:** with the setting off, Comet leaves these joins to Spark and
  still runs the rest of the query. It is there for q21, which joins `lineitem` to itself with the
  extra condition that the suppliers differ. Comet's own join is slow on that query. DataFusion has an
  open issue for a known cause,
  [apache/datafusion#25923](https://github.com/apache/datafusion/issues/25923), but that may not
  explain all of it.

Each row is a full run of the 22 queries, twice:

| Spark + Comet | Total (s) | q21 (s) |
|---|---:|---:|
| Both defaults | 3,050 | 923 |
| zstd, default join setting | 2,642 | 898 |
| zstd, join setting off (used on this page) | 1,918 | 179 |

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

Each engine used the same settings for all queries. Comet's join setting is the only one chosen because
of a single query. The runs used Ballista's
[cluster benchmark harness](https://github.com/apache/datafusion-ballista/tree/main/benchmarks/cluster).

## Seconds per query

| Query | Spark | Spark + Comet | Unplugged, staged | Unplugged, pipelined |
|---|---:|---:|---:|---:|
| q1 | 642.1 | 30.5 | 19.8 | 18.3 |
| q2 | 55.5 | 30.5 | 16.6 | 13.8 |
| q3 | 114.5 | 78.2 | 171.4 | 129.2 |
| q4 | 80.7 | 26.1 | 15.6 | 11.6 |
| q5 | 237.9 | 172.2 | 402.3 | 300.2 |
| q6 | 26.3 | 8.3 | 6.5 | 4.7 |
| q7 | 127.1 | 109.3 | 52.6 | 36.2 |
| q8 | 258.9 | 233.4 | 34.5 | 117.6 |
| q9 | 339.5 | 316.6 | 128.7 | 209.7 |
| q10 | 99.7 | 69.9 | 115.9 | 134.7 |
| q11 | 40.1 | 32.8 | 3.3 | 2.8 |
| q12 | 61.8 | 27.5 | 19.2 | 23.0 |
| q13 | 77.9 | 26.7 | 38.7 | 30.0 |
| q14 | 43.5 | 21.5 | 18.0 | 13.2 |
| q15 | 107.5 | 40.3 | 18.3 | 28.9 |
| q16 | 26.1 | 14.6 | 10.8 | 7.4 |
| q17 | 476.3 | 272.0 | 170.2 | 141.2 |
| q18 | 360.8 | 151.1 | 148.8 | 249.6 |
| q19 | 50.0 | 23.3 | 15.6 | 12.9 |
| q20 | 69.6 | 41.1 | 51.6 | 44.3 |
| q21 | 324.9 | 179.3 | 261.6 | 208.9 |
| q22 | 37.6 | 12.9 | 21.6 | 12.2 |
| **Total** | **3,658.4** | **1,918.1** | **1,741.7** | **1,750.2** |

## Peak memory per query

GiB, for the executor that used more.

| Query | Spark | Spark + Comet | Unplugged, staged | Unplugged, pipelined |
|---|---:|---:|---:|---:|
| q1 | 36.5 | 4.7 | 0.6 | 0.6 |
| q2 | 50.6 | 12.3 | 5.8 | 7.5 |
| q3 | 50.8 | 16.0 | 8.7 | 11.9 |
| q4 | 58.4 | 22.9 | 5.8 | 5.0 |
| q5 | 58.4 | 24.6 | 9.7 | 9.0 |
| q6 | 58.4 | 19.4 | 1.6 | 1.5 |
| q7 | 58.4 | 18.3 | 11.9 | 10.5 |
| q8 | 58.5 | 29.4 | 5.5 | 6.4 |
| q9 | 58.5 | 34.3 | 14.5 | 10.5 |
| q10 | 58.5 | 18.6 | 8.4 | 11.5 |
| q11 | 58.5 | 17.2 | 3.8 | 9.6 |
| q12 | 58.5 | 16.1 | 7.1 | 4.0 |
| q13 | 58.5 | 15.7 | 7.2 | 6.4 |
| q14 | 58.5 | 16.8 | 7.6 | 5.2 |
| q15 | 58.6 | 16.5 | 6.2 | 5.2 |
| q16 | 58.5 | 22.1 | 7.8 | 8.6 |
| q17 | 59.0 | 18.0 | 9.6 | 8.6 |
| q18 | 59.0 | 19.9 | 33.6 | 10.1 |
| q19 | 58.5 | 20.3 | 6.0 | 1.1 |
| q20 | 58.6 | 20.3 | 10.6 | 10.4 |
| q21 | 58.6 | 21.1 | 10.7 | 7.3 |
| q22 | 58.6 | 15.7 | 10.5 | 3.4 |
