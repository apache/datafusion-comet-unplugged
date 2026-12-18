<!--
SPDX-License-Identifier: Apache-2.0
SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements
-->

# Spark Connect compatibility

This page covers the DataFrame API and the rest of the [Spark Connect] protocol, as served by
[`comet-connect`](../user-guide/spark-connect.md). The [differences in SQL](sql.md) apply here too.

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

[Spark Connect]: https://spark.apache.org/docs/latest/spark-connect-overview.html
