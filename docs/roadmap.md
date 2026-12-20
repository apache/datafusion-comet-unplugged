<!--
SPDX-License-Identifier: Apache-2.0
SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements
-->

# Roadmap

Comet Unplugged is a research project, so this is an order of work, not a set of promises or dates. It
follows from [what works today](compatibility/README.md): what comes first is what gives wrong answers
without an error, then what holds back the most queries.

The counts are queries of Comet's SQL file tests, measured on 2026-12-20, when 4,267 of 5,397 passed.
Each failing query is counted once, under the first problem it hits or the one that broke the setup of
its file. Fixing that can uncover another problem, so the counts say where to look first, not how many
queries a fix will gain.

Functions are written here first, in `src`, and move to [datafusion-spark] later, with the care that a
released library needs. Those that are in a pull request there are in
[`crates/functions`](../crates/functions/VENDORED.md). The SQL parser and planner are a
[copy](../crates/sql/VENDORED.md) of a pull request to datafusion-spark, and fixes to them go there too.

## 1. No silent wrong answers

- **`FROM a, b JOIN c`** joins `b` and `c` first, where Spark joins from left to right
  ([datafusion-spark#520]).
- **Timestamp columns of files and tables** keep the time zone of their type, mostly UTC, so `hour(ts)` is
  wrong when the session has another zone.
- **The fields of an interval's type** are not kept, so `INTERVAL 1 DAY` has the type `interval day to
  second` and is written as `INTERVAL '1 00:00:00' DAY TO SECOND`.
- **Other answers that differ** in 379 queries of Comet's tests, with no large group left. Among them are
  `NULL`s in `arrays_overlap` and `arrays_zip`, `parse_url` of something that is not a URL, and `max` and
  `min` of 0.0 and -0.0, where Spark keeps the first.
- **Errors that Spark raises and we do not**, in 70 of those 379 queries. 19 of them have two expressions
  that share a part, such as `element_at(m1, 1 / x), element_at(m2, 1 / x)`. Spark evaluates that part once
  for all rows, even those that do not need it.
- The rest of the functions with a [different result](compatibility/functions.md).

## 2. What holds back the most queries

| Problem | Queries |
|---|---|
| `COLLATE` | 167 |
| The `TIME` type | 137 |
| Missing functions: `window`, the sketches and others | 118 |
| Arguments that are not coerced, and a few casts | 50 |
| Operands and sort keys that Spark does not evaluate | 23 |

The result types come next, with 58 queries.

## 3. SQL and DataFrame features

- `LATERAL` subqueries, `LEFT JOIN LATERAL` with a generator, and several generators in one `SELECT`.
- `TABLESAMPLE`, and `DISTRIBUTE BY`.
- `SHOW TABLES`, `USE`, `CACHE TABLE`, Spark's output of `DESCRIBE`, and querying a file by its path.
- Two columns of the same name in a query, such as `SELECT a, a`.
- Tables without a `LOCATION` on a Ballista cluster.
- In DataFrames: `fillna`, `dropna`, `replace` and `describe`.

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
