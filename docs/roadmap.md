<!--
SPDX-License-Identifier: Apache-2.0
SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements
-->

# Roadmap

Comet Unplugged is a research project, so this is an order of work, not a set of promises or dates. It
follows from [what works today](compatibility/README.md): what comes first is what gives wrong answers
without an error, then what holds back the most queries.

The counts are queries of Comet's SQL file tests, measured on 2026-12-19, when 2,919 of 5,397 passed.
Each failing query is counted once, under the first problem it hits or the one that broke the setup of
its file. Fixing that can uncover another problem, so the counts say where to look first, not how many
queries a fix will gain.

Most fixes belong upstream, in [datafusion-spark] or DataFusion. A function that a query needs before
then can go in `src/functions.rs`, or in [`crates/functions`](../crates/functions/VENDORED.md) if it is
already in a pull request there. The SQL parser and planner are a [copy](../crates/sql/VENDORED.md) of a
pull request to datafusion-spark, and fixes to them go there too.

## 1. No silent wrong answers

- **`sum` of integers** wraps on overflow, where Spark gives an error in ANSI mode.
- **`FROM a, b JOIN c`** joins `b` and `c` first, where Spark joins from left to right
  ([datafusion-spark#520]).
- **`TIMESTAMP`** has no time zone, where Spark's is in the session's time zone.
- **Other answers that differ** in 388 queries of Comet's tests, with no large group left. Among them are
  `NULL`s in `arrays_overlap` and `arrays_zip`, arrays and structs cast to strings, and `parse_url` of
  something that is not a URL.
- The rest of the functions with a [different result](compatibility/functions.md).

## 2. What holds back the most queries

| Problem | Queries |
|---|---|
| Missing functions: `timestamp_seconds`, `regexp_extract`, `sequence`, `exists`, `explode_outer`, `unix_timestamp`, `first`, `last`, `max_by`, `mode`, `transform` and others | 879 |
| Casts that DataFusion does not do, or does differently, such as booleans to decimals | 227 |
| Arguments that are not coerced, such as a string given to `date_add` | 183 |
| `COLLATE` | 159 |
| The `TIME` type | 137 |
| `PIVOT` | 36 |

The result types come next. `row_number`, `ntile`, `cardinality` and `approx_count_distinct` give unsigned
64-bit integers, which clients see as `decimal(20,0)`.

## 3. SQL and DataFrame features

- Generators in the `SELECT` list, and lateral joins and subqueries. `LATERAL VIEW` takes only `explode`.
- `PIVOT` and `UNPIVOT`, the functions that take a lambda function other than `filter`, `TABLESAMPLE`, and `DISTRIBUTE BY`.
- `SHOW TABLES`, `USE`, `CACHE TABLE`, Spark's output of `DESCRIBE`, and querying a file by its path.
- Two columns of the same name in a query, such as `SELECT a, a`.
- Tables without a `LOCATION` on a Ballista cluster.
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
[datafusion-spark#520]: https://github.com/apache/datafusion-spark/issues/520
[epic]: https://github.com/apache/datafusion-comet-unplugged/issues/4
