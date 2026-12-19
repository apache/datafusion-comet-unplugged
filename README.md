<!--
SPDX-License-Identifier: Apache-2.0
SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements
-->

# Comet Unplugged

> [!WARNING]
> Comet Unplugged is a research project. It is not intended for production use, makes no
> compatibility guarantees, and may change or be abandoned at any time. To accelerate Spark
> workloads in production, use the [Apache DataFusion Comet] Spark plugin.

Comet Unplugged runs Spark SQL on [Apache DataFusion Ballista], with no Spark and no JVM. It is
Ballista's scheduler and executor, set up to behave like Spark:

- It parses and plans SQL with a [parser and planner for Spark SQL](crates/sql/VENDORED.md).
- It uses the Spark-compatible functions of [datafusion-spark] instead of DataFusion's functions
  of the same names.
- It defaults to Spark 4's null ordering and ANSI mode.
- It serves the [Spark Connect] protocol, so PySpark and other Spark Connect clients can use it.

## Why

The Comet plugin speeds up Spark by running parts of a query natively, inside Spark. It keeps
Spark's results, and when it can't run part of a query natively, Spark runs it instead. The cost
is that every executor still runs a JVM, and its memory is split three ways: JVM heap, off-heap
memory for Comet, and Spark's memory overhead. Each has to be sized and tuned on its own.

Some workloads would give up some Spark compatibility for cheaper, simpler execution. Comet
Unplugged is a way to find out how much of Spark SQL runs correctly on DataFusion and Ballista
alone, and what that saves.

Compared with the Comet plugin, the expected gains are:

- **One process and one memory pool per executor**, with no JVM heap or off-heap split to tune.
- **No JVM**, so no garbage collection pauses and no JVM startup or warm-up time.
- **Native execution end to end**, with no conversions between Spark rows and Arrow batches, and
  no data passed between the JVM and native code.
- **A smaller deployment**: native binaries and no Spark installation.

The first [benchmark results](#benchmarks) cover memory and speed. The rest is not measured yet.

What it gives up:

- **Compatibility.** Results match Spark only as far as datafusion-spark and DataFusion
  implement Spark's behavior. A query Comet Unplugged can't run fails, because there is no Spark
  to fall back to.
- **The Spark ecosystem.** There is no Hive metastore or other catalog, no Python or Scala UDFs,
  and no Spark data sources beyond Parquet, CSV and JSON files.

Use the Comet plugin when results must match Spark, and consider Comet Unplugged when lower cost
matters more and the workload fits what it supports.

[Apache DataFusion Comet]: https://datafusion.apache.org/comet/
[Apache DataFusion Ballista]: https://datafusion.apache.org/ballista/
[datafusion-spark]: https://github.com/apache/datafusion-spark
[Spark Connect]: https://spark.apache.org/docs/latest/spark-connect-overview.html

## Benchmarks

On queries derived from TPC-H at 1 TB, Comet Unplugged's executors held **64% less memory on average
than Comet's** in its default staged mode, and **74% less** in
[pipelined mode](docs/user-guide/pipelined-execution.md). Pipelined mode also cut peak memory by 65%.
Staged mode's peak was about the same as Comet's, because of one query.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/benchmarks/tpch-sf1000-memory-dark.svg">
  <img alt="Bar chart of memory held by each executor. Average: Spark 54.0 GiB, Spark with Comet 16.2, Unplugged staged 5.8, Unplugged pipelined 4.3. Peak: Spark 59.0 GiB, Spark with Comet 34.3, Unplugged staged 33.6, Unplugged pipelined 11.9" src="docs/benchmarks/tpch-sf1000-memory.svg">
</picture>

Both modes ran the 22 queries about 1.1 times as fast as Comet and 2.1 times as fast as Spark:

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/benchmarks/tpch-sf1000-time-dark.svg">
  <img alt="Bar chart of the time to run all 22 queries: Spark 61 minutes, Spark with Comet 32, Comet Unplugged 29 in both modes" src="docs/benchmarks/tpch-sf1000-time.svg">
</picture>

This is one benchmark on one small cluster. Memory is what the executors held, not the least they
need, and Spark's mostly reflects its heap size. Comet ran with
[two settings changed](docs/benchmarks/tpch-sf1000.md#comet-settings) to make it faster, and pipelined
mode ran with [a fix](https://github.com/apache/datafusion-ballista/pull/3088) that is not in Ballista
56.0.0.
[TPC-H SF1000](docs/benchmarks/tpch-sf1000.md) has the setup, the results of each query, and where
Comet is faster.

## Quick start

Build the binaries, then run a query. Without `--scheduler`, `comet-sql` starts a scheduler and an
executor in its own process:

```shell
cargo build --release
target/release/comet-sql -c "SELECT concat('a', 'b'), 7 / 2"
```

[Running](docs/user-guide/running.md) covers starting a cluster, and
[Spark Connect](docs/user-guide/spark-connect.md) covers connecting PySpark to it.

## Documentation

- [Contributing](CONTRIBUTING.md): building, testing and license headers
- [Spark coverage](docs/compatibility/README.md): what works, and where results differ from Spark's
- [Roadmap](docs/roadmap.md): what comes next
- [User guide](docs/README.md#user-guide): running a cluster, pipelined execution and Spark Connect
- [Benchmarks](docs/README.md#benchmarks): time and memory compared with Spark and Comet
