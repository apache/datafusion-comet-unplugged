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

- It parses SQL with the Spark SQL dialect.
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

These are hypotheses that the project sets out to measure, not results yet.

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

## Building

```shell
cargo build --release
```

Every source file starts with the Apache license header in SPDX form, which CI checks with
[HawkEye](https://github.com/korandoru/hawkeye) 7. `hawkeye format` adds it to new files.

## Running

Start a scheduler and one or more executors. They take the same options as Ballista's
`ballista-scheduler` and `ballista-executor` (see `--help`):

```shell
target/release/comet-scheduler
target/release/comet-executor --scheduler-host localhost
```

Run SQL with `comet-sql`, from `--command`, `--file` or stdin:

```shell
target/release/comet-sql --scheduler df://localhost:50050 \
  -c "CREATE EXTERNAL TABLE t STORED AS PARQUET LOCATION '/data/t'" \
  -c "SELECT concat(a, b), count(*) FROM t GROUP BY 1"
```

Without `--scheduler`, `comet-sql` starts a scheduler and an executor in its own process.

A Rust application gets the same session from `comet_unplugged::remote` or `comet_unplugged::standalone`.

### Pipelined execution

By default, Ballista runs a query's stages one after another, and each stage writes its output to
shuffle files that the next stage reads. In Ballista's pipelined execution mode, which is
experimental, every task of a query starts at once and record batches stream from one stage to the
next over Arrow Flight, as in Trino. Queries can return sooner, but:

- A failed task fails the query instead of being retried.
- A query waits until the cluster has free slots for all the tasks of its widest stage at once.

The scheduler only runs pipelined queries when it pushes tasks to executors, so start the
scheduler and the executors with the `push-staged` policy:

```shell
target/release/comet-scheduler --scheduler-policy push-staged
target/release/comet-executor --scheduler-host localhost --task-scheduling-policy push-staged
```

Then pass `--pipelined` to `comet-sql` or `comet-connect`, or `SET ballista.execution.mode =
pipelined` in a session. A scheduler that pulls tasks fails a pipelined query with an error that
says so. Without `--scheduler`, `comet-sql --pipelined` starts its scheduler and executor with
`push-staged` itself. There, `SET` comes too late: the scheduler in the process keeps the settings
the session started with.

In Rust, pass `comet_unplugged::pipelined(comet_unplugged::spark_session_config())?` to
`comet_unplugged::remote_with_config` or `comet_unplugged::standalone_with_config`.

## Spark Connect

`comet-connect` serves the [Spark Connect] protocol of Spark 4.1, so PySpark and other Spark Connect
clients can run queries on a `comet-scheduler`:

```shell
target/release/comet-connect --scheduler df://localhost:50050
```

Without `--scheduler`, queries run on DataFusion in the `comet-connect` process, without Ballista.
Clients connect to port 15002, Spark's default:

```python
from pyspark.sql import SparkSession
spark = SparkSession.builder.remote("sc://localhost:15002").getOrCreate()
spark.read.parquet("/data/t").groupBy("a").count().show()
```

The pure client package, `pyspark-client`, is enough: it needs no JVM. `tests/pyspark/smoke.py`
runs a set of DataFrame and SQL operations against a server, and `tests/pyspark/parity.sh` runs
PySpark's own Spark Connect test suites against one. The suites of PySpark 4.1 need pandas 2: some
of their helpers do not import with pandas 3.

It is a proof of concept. It supports `spark.sql`, reading Parquet, CSV and JSON files and tables,
`createDataFrame`, schemas given as DDL strings, temporary views, and the common DataFrame
operations: `select`, `filter`, `withColumn`, `groupBy` with `agg`, `rollup` and `cube`, `join`,
`lateralJoin`, `union`, `intersect`, `subtract`, `distinct`, `dropDuplicates`, `orderBy`, `limit`,
`show`, `printSchema`, `explain` and `spark.conf`. It supports window functions, scalar, `EXISTS`
and `IN` subqueries of DataFrames, and the generators `explode`, `posexplode`, `inline`, their
`_outer` forms and `stack`, in `select`, `spark.tvf` and SQL. It supports `sample`, `unpivot`,
`to`, and `df.stat`'s `corr`, `cov`, `crosstab` and `approxQuantile`.

`df.write` writes Parquet, CSV and JSON files, partitioned or not, with Spark's save modes.
`saveAsTable` and `writeTo` create managed tables, whose files are under `spark.sql.warehouse.dir`
(`spark-warehouse` in the server's working directory), and `insertInto` appends to or overwrites a
table. Tables are registered with the session that created them: they are not kept in a metastore.
Reading a directory finds its `key=value` partition directories, as Spark does, and a schema given
to the reader replaces the inferred one.

`spark.catalog` lists and looks up databases, tables, columns and functions, drops temporary views,
and creates a table from a path. Its caching calls do nothing. It does not support:

- Python UDFs, pandas UDFs, `mapInPandas` and `applyInPandas`.
- `pivot`, `observe`, streaming, ML and artifacts, and writing ORC, text or JDBC.
- Generators in a `LATERAL` join in SQL (`FROM t, LATERAL explode(t.a)`). They work in
  `DataFrame.lateralJoin`.
- `avg` over a sliding window frame, which datafusion-spark's `avg` does not support yet.
- Two output columns with the same name, such as `select(rand(1), rand(1))`, which DataFusion
  does not allow.
- Reattaching to an operation after the connection breaks.

Results are computed by DataFusion. SQL is parsed with Spark's rules for literal types and column
names, so `SELECT 1` is an `int` named `1`, but functions are resolved by name, with the Spark
functions of datafusion-spark first, and types are coerced by DataFusion's rules, not Spark's.
`rand` and `randn` with a seed repeat their values on every run, but not Spark's values, and
`sample` keeps a different set of rows than Spark does for the same seed.

## Differences from Spark

- Tables are registered with DataFusion's `CREATE EXTERNAL TABLE`. Spark's `CREATE TABLE ... USING` is
  not supported, and there is no Hive metastore or other catalog.
- Type coercion and casts are DataFusion's where datafusion-spark does not yet implement Spark's.
- Functions that datafusion-spark does not implement are DataFusion's, when DataFusion has a function
  of that name.
- DataFusion's other names for a function that datafusion-spark implements are not available, such as
  `array_has` and `list_has` for `array_contains`, or `datetrunc` for `date_trunc`.
- Settings are DataFusion's and Ballista's (`SET datafusion.execution.enable_ansi_mode = false`), plus
  the `spark.*` options of datafusion-spark. Spark's own settings, such as `spark.sql.ansi.enabled`, are
  not recognized.
