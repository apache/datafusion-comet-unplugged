<!--
SPDX-License-Identifier: Apache-2.0
SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements
-->

# Spark Connect

The DataFrame API and the rest of the [Spark Connect] protocol, as served by
[`comet-connect`](../user-guide/spark-connect.md). It is a proof of concept. [Spark SQL](sql.md),
[functions](functions.md) and [types](types.md) apply here too, and [Spark coverage](README.md) says
what the statuses mean.

- Tables are registered with the session that created them: they are not kept in a metastore. The files
  of managed tables are under `spark.sql.warehouse.dir` (`spark-warehouse` in the server's working
  directory).
- Reading a directory finds its `key=value` partition directories, as Spark does, and a schema given to
  the reader replaces the inferred one.
- The caching calls of `spark.catalog` and `DataFrame` do nothing.
- `sample` keeps a different set of rows than Spark does for the same seed.
- ML, artifacts, writing to JDBC, and reattaching to an operation after the connection breaks are not
  supported.

<!-- Written by tests/coverage/coverage.py. Do not edit by hand. -->

## DataFrame

| Feature | Status | Details |
|---|---|---|
| `select`, `filter`, `withColumn` | Same as Spark |  |
| `select` with `from_csv` and `struct.*` | Same as Spark |  |
| `from_json` with a `StructType` | Same as Spark |  |
| `groupBy`, `agg` | Same as Spark |  |
| `rollup`, `cube` | Same as Spark |  |
| `groupBy().pivot` | Same as Spark |  |
| `groupBy().pivot` that finds the values | Same as Spark |  |
| `join` | Same as Spark |  |
| `lateralJoin` | Fails | Physical plan does not support logical expression OuterReferenceColumn(Field { name: "xs", data\_type: List(Field { name: "element", data\_... |
| `union`, `unionByName` | Same as Spark |  |
| `intersect`, `subtract` | Same as Spark |  |
| `distinct`, `dropDuplicates` | Same as Spark |  |
| `orderBy`, `limit`, `offset` | Same as Spark |  |
| `sample` | Same as Spark |  |
| `unpivot` | Same as Spark |  |
| `fillna`, `dropna`, `replace` | Fails | Spark Connect: relation DropNa is not supported |
| `withColumnRenamed`, `drop` | Same as Spark |  |
| `describe`, `summary` | Fails | Spark Connect: relation Describe is not supported |
| `stat.corr`, `stat.cov` | Fails | Spark Connect: relation FillNa is not supported |
| `stat.crosstab`, `stat.approxQuantile` | Different result | `2.5`, Spark gives `2.0` |
| `stat.freqItems` | Fails | Spark Connect: relation FreqItems is not supported |
| `observe` | Fails | Spark Connect: relation CollectMetrics is not supported |
| `repartition`, `coalesce` | Same as Spark |  |
| `cache`, `persist` | Same as Spark |  |
| `toPandas` | Same as Spark |  |
| `toArrow` | Same as Spark |  |
| `explain` | Same as Spark |  |
| `createDataFrame` | Same as Spark |  |
| Two columns of the same name | Fails | Projections require unique expression names but the expression "\_\_r1.id" at position 0 and "\_\_r1.id" at position 1 have the same name. Co... |

## Columns

| Feature | Status | Details |
|---|---|---|
| Window functions | Same as Spark |  |
| Generators in `select` | Same as Spark |  |
| `F.transform`, `F.filter`, `F.aggregate` | Same as Spark |  |
| `F.when().otherwise()` | Same as Spark |  |
| `cast`, `try_cast` | Same as Spark |  |
| `getItem`, `getField`, `withField` | Fails | Spark Connect: expression UpdateFields is not supported |
| `isin`, `between`, `like` | Same as Spark |  |
| Scalar, `exists` and `in` subqueries | Same as Spark |  |

## Reading and writing

| Feature | Status | Details |
|---|---|---|
| Parquet | Same as Spark |  |
| CSV | Same as Spark |  |
| JSON | Same as Spark |  |
| ORC | Fails | Spark Connect: writing format "orc" is not supported |
| Text | Fails | Spark Connect: writing format "text" is not supported |
| CSV with `inferSchema` | Different type | `bigint`, Spark gives `int` |
| `mode('append')` | Same as Spark |  |
| `mode('overwrite')` | Same as Spark |  |
| `mode('ignore')` | Same as Spark |  |
| `mode('error')` fails on existing data | Same as Spark |  |
| `partitionBy` | Same as Spark |  |
| `saveAsTable`, `insertInto` | Same as Spark |  |
| `writeTo` | Same as Spark |  |

## User-defined functions

| Feature | Status | Details |
|---|---|---|
| Python UDFs | Fails | Spark Connect: expression CommonInlineUserDefinedFunction is not supported |
| pandas UDFs | Fails | Spark Connect: expression CommonInlineUserDefinedFunction is not supported |
| Python UDTFs | Fails | Spark Connect: relation CommonInlineUserDefinedTableFunction is not supported |
| `mapInPandas` | Fails | Spark Connect: relation MapPartitions is not supported |
| `groupBy().applyInPandas` | Fails | Spark Connect: relation GroupMap is not supported |

## Session

| Feature | Status | Details |
|---|---|---|
| `spark.conf` | Same as Spark |  |
| `spark.catalog` | Same as Spark |  |
| Global temporary views | Fails | Spark Connect: global temporary views are not supported |
| `spark.range` | Same as Spark |  |
| Structured Streaming | Fails | `readStream` reads a batch |

<!-- End of the part written by tests/coverage/coverage.py. -->

[Spark Connect]: https://spark.apache.org/docs/latest/spark-connect-overview.html
