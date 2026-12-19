<!--
SPDX-License-Identifier: Apache-2.0
SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements
-->

# Roadmap

Comet Unplugged is a research project, so this is an order of work, not a set of promises or dates. It
follows from [what works today](compatibility/README.md): what comes first is what gives wrong answers
without an error, then what holds back the most queries.

The counts are queries of Comet's SQL file tests, measured on 2026-12-19, when 1,697 of 5,397 passed.
Each failing query is counted once, under the first problem it hits or the one that broke the setup of
its file. Fixing that can uncover another problem, so the counts say where to look first, not how many
queries a fix will gain.

Most fixes belong upstream, in [datafusion-spark], DataFusion or sqlparser-rs. A function that a query
needs before then can go in `src/functions.rs`.

## 1. No silent wrong answers

- **ANSI overflow.** `SELECT 2147483647 + 1` gives `-2147483648`, where Spark gives an error. So do
  `*` and `sum`. Division by zero and invalid casts do give errors.
- **Array index out of bounds** gives `NULL`, where Spark gives an error. `array[i]` also counts from 1,
  where Spark counts from 0.
- **`date_format`** does not read Spark's patterns: `yyyy-MM-dd` comes back as it is.
- **`3.0D`** is read as `3.0 AS D`.
- **Backslash escapes** in strings are kept as they are written.
- **`TIMESTAMP`** has no time zone, where Spark's is in the session's time zone.
- The rest of the functions with a [different result](compatibility/functions.md).

## 2. What holds back the most queries

| Problem | Queries |
|---|---|
| Missing functions: `sort_array`, `filter`, `get_json_object`, `timestamp_seconds`, `sequence`, `first`, `last`, `max_by`, `regexp_extract`, `percentile`, `split` and others | 874 |
| Casts written as functions: `double(x)`, `date(x)`, `timestamp(x)` | 581 |
| `CREATE TABLE ... USING ... AS SELECT`, and tables that a failed statement did not create | 371 |
| Literal suffixes inside parentheses: `(1.5D)` | 255 |
| `TIMESTAMP_NTZ` | 177 |
| Arguments that are not coerced, such as a string given to `date_add` | 155 |
| The `TIME` type | 135 |
| `COLLATE` | 119 |
| `SET spark.sql.*` | 63 |

`CREATE TABLE ... USING` itself is not in the counts, because the tests create those tables in another
way. Nearly every file of Comet's tests starts with one.

The result types come next. `row_number`, `ntile`, `cardinality` and `approx_count_distinct` give unsigned
64-bit integers, which clients see as `decimal(20,0)`, and arithmetic on decimal literals gives `double`.

## 3. SQL and DataFrame features

- Generators in the `SELECT` list, `LATERAL VIEW` and lateral joins. A generator works only as
  `FROM explode(...)`, and in `DataFrame.select`.
- `PIVOT` and `UNPIVOT`, `DIV`, `RLIKE`, `!`, `~`, lambdas and pipe syntax.
- `CREATE TEMPORARY VIEW`, `SHOW TABLES`, `DESCRIBE`, and querying a file by its path.
- In DataFrames: `fillna`, `dropna`, `replace`, `describe`, `pivot` and the higher-order functions.

## 4. Beyond single queries

- **Benchmarks.** TPC-H, then TPC-DS: time and memory against Spark with the Comet plugin, on the same
  hardware. This is what the project sets out to find, and it goes on beside the rest.
- **Catalogs.** Hive metastore, Iceberg REST and Glue, then Iceberg reads.
- **The suite on a Ballista cluster.** It runs in one process today, so it does not find what breaks when
  plans are sent to executors.
- **Releases.** Binaries and container images.

## Not planned

These need a JVM or a Python worker, or are far from the project's question: Python, pandas and Scala
UDFs, Structured Streaming, ML, and the XML, sketch and geospatial functions.

The [epic] tracks the work.

[datafusion-spark]: https://github.com/apache/datafusion-spark
[epic]: https://github.com/apache/datafusion-comet-unplugged/issues/4
