<!--
SPDX-License-Identifier: Apache-2.0
SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements
-->

# Spark SQL

The syntax and statements of Spark SQL. [Functions](functions.md) and
[types and casts](types.md) have pages of their own, and [Spark coverage](README.md) says what the
statuses mean.

SQL is parsed and planned by `datafusion-spark-sql`, of which this repository has a
[copy](../../crates/sql/VENDORED.md). What it cannot plan is an error. It is not given to DataFusion's
planner, which can plan some of the same syntax with another meaning.

- `CREATE TABLE ... USING ... LOCATION` registers files as a table, and so does DataFusion's
  `CREATE EXTERNAL TABLE`. There is no Hive metastore or other catalog.
- A table without a `LOCATION` is kept in the memory of the session. `comet-connect` can query one when it
  runs without a scheduler, but queries on Ballista cannot.
- DataFusion's `COPY (query) TO` is planned by DataFusion, with the query in it.
- Through `comet-connect`, `SET` and `RESET` take any setting of Spark, and show it as Spark does. Few have an
  effect: `spark.sql.ansi.enabled`, `spark.sql.session.timeZone`, `spark.sql.mapKeyDedupPolicy`,
  `spark.sql.jsonGenerator.ignoreNullFields` and `spark.sql.sources.default`. `SET` without a key shows only
  the settings that the session changed.
- `comet-sql` takes DataFusion's and Ballista's settings (`SET datafusion.execution.enable_ansi_mode = false`),
  the `spark.*` options of datafusion-spark, `spark.sql.ansi.enabled` and `spark.sql.session.timeZone`.
- `CREATE FUNCTION ... RETURN expr` makes a SQL function, scalar or aggregate, that lasts as long as the
  session, with or without `TEMPORARY`. A call is replaced by the body when the query is planned, so it also
  runs on Ballista. A function cannot take the name of a built-in function, and `DROP FUNCTION` drops only SQL
  functions. Not supported:
  - a body that is a query (`RETURNS TABLE`, `RETURN SELECT ...`) or that has a subquery;
  - a window function in the body, and a SQL aggregate function used as a window function, with `OVER`;
  - `DISTINCT` in a call to a SQL aggregate function;
  - a function name with a schema.

  `CREATE OR REPLACE FUNCTION` that makes an aggregate function with the name of a scalar one leaves the
  scalar one, which calls still get. `DROP FUNCTION` it first.
- A pivot differs from Spark's in two cases. A `NaN` in the list of values gets the rows that have one, where
  Spark gives `NULL`. Binary values are compared by what they contain, as Spark does only from 4.2 on.

<!-- Written by tests/coverage/coverage.py. Do not edit by hand. -->

## Queries

| Feature | Status | Details |
| --- | --- | --- |
| `WHERE`, `ORDER BY`, `LIMIT`, `OFFSET` | Same as Spark | |
| `GROUP BY`, `HAVING` | Same as Spark | |
| `GROUP BY ALL` | Same as Spark | |
| `GROUP BY` an output position | Same as Spark | |
| `ROLLUP` | Same as Spark | |
| `CUBE` | Same as Spark | |
| `GROUPING SETS` | Same as Spark | |
| Aggregate `FILTER (WHERE ...)` | Same as Spark | |
| `SELECT DISTINCT` | Same as Spark | |
| `SELECT * EXCEPT` | Same as Spark | |
| `SELECT struct.*` | Same as Spark | |
| Alias used later in the same `SELECT` | Fails | Cannot resolve column `a`. Available columns: emp.id, emp.name, emp.dept, emp.salary |
| Common table expressions | Same as Spark | |
| Recursive common table expressions | Same as Spark | |
| `VALUES` as a table | Same as Spark | |
| `VALUES` without parentheses | Same as Spark | |
| `UNION`, `INTERSECT`, `EXCEPT` | Same as Spark | |
| `MINUS` | Same as Spark | |
| `PIVOT` | Same as Spark | |
| `UNPIVOT` | Same as Spark | |
| `PIVOT` and `UNPIVOT` of several columns | Same as Spark | |
| `TABLESAMPLE` | Fails | TABLESAMPLE is not supported |
| `SORT BY`, `DISTRIBUTE BY` | Fails | Physical plan does not support DistributeBy partitioning |
| Pipe syntax `\|>` | Same as Spark | |
| Hints | Same as Spark | |

## Joins and subqueries

| Feature | Status | Details |
| --- | --- | --- |
| `INNER`, `LEFT`, `RIGHT`, `FULL` joins | Same as Spark | |
| `LEFT SEMI`, `LEFT ANTI` | Same as Spark | |
| `JOIN ... USING`, `NATURAL JOIN` | Same as Spark | |
| `CROSS JOIN` | Same as Spark | |
| `LATERAL` subquery | Fails | LATERAL subqueries are not supported |
| Scalar subquery | Same as Spark | |
| Correlated scalar subquery | Same as Spark | |
| `EXISTS`, `IN` | Same as Spark | |
| `NOT IN` with a null | Same as Spark | |

## Window functions

| Feature | Status | Details |
| --- | --- | --- |
| `PARTITION BY`, `ORDER BY` | Same as Spark | |
| `ROWS` frame | Same as Spark | |
| `RANGE` frame | Same as Spark | |
| `avg` over a sliding frame | Same as Spark | |
| Named `WINDOW` | Same as Spark | |
| `IGNORE NULLS` | Same as Spark | |

## Generators

| Feature | Status | Details |
| --- | --- | --- |
| Generator in `FROM` | Same as Spark | |
| Generator in the `SELECT` list | Same as Spark | |
| `LATERAL VIEW` | Same as Spark | |
| `LATERAL` join with a generator | Same as Spark | |

## Expressions

| Feature | Status | Details |
| --- | --- | --- |
| Literal suffixes `1L`, `1Y`, `3.0D`, `1.5BD` | Same as Spark | |
| Binary literals `X'1F'` | Same as Spark | |
| Double-quoted strings | Same as Spark | |
| Backslash escapes in strings | Same as Spark | |
| Raw strings `r'\d'` | Same as Spark | |
| `INTERVAL` arithmetic | Same as Spark | |
| `DIV` | Same as Spark | |
| `!`, `<=>` | Same as Spark | |
| Bitwise `&`, `\|`, `^`, `~` | Same as Spark | |
| `CASE` | Same as Spark | |
| `LIKE`, `ILIKE`, `RLIKE` | Same as Spark | |
| `LIKE ANY` | Same as Spark | |
| `::` casts | Same as Spark | |
| Casts as functions `int(x)` | Same as Spark | |
| Lambdas | Same as Spark | |
| Array index and map key `a[0]`, `m['k']` | Same as Spark | |
| Struct field `s.a` | Same as Spark | |
| `EXTRACT` | Same as Spark | |
| Named arguments `f(x => 1)` | Fails | mask does not support named arguments |
| Parameters | Fails | Placeholder '$a' was not provided a value for execution. |

## Statements

| Feature | Status | Details |
| --- | --- | --- |
| `CREATE TEMPORARY VIEW` | Same as Spark | |
| `CREATE TABLE ... USING` | Same as Spark | |
| `CREATE TABLE ... AS SELECT` | Same as Spark | |
| `INSERT INTO` | Same as Spark | |
| `INSERT OVERWRITE` | Same as Spark | |
| `DROP TABLE` | Same as Spark | |
| `CREATE DATABASE`, `USE` | Fails | Statement is not supported: USE db\_one |
| `SHOW TABLES` | Fails | Statement is not supported: SHOW TABLES LIKE 'emp' |
| `DESCRIBE TABLE` | Different result | `[[id, Int32, YES], [name, Utf8, YES], [dept, Utf8, YES], ...`, Spark gives `[[id, int, NULL], [name, string, NULL], [dept, string, NU...` |
| `SET spark.sql.*` | Same as Spark | |
| `CACHE TABLE` | Fails | Statement is not supported: CACHE TABLE emp |
| `CREATE FUNCTION` with a SQL body | Partial Support | see #35 |
| Session variables | Fails | External error: Expected a statement, found 'DECLARE' at line 1, column 1 |
| Query a file by path | Fails | Table or view not found: parquet.&lt;dir>/t |

<!-- End of the part written by tests/coverage/coverage.py. -->
