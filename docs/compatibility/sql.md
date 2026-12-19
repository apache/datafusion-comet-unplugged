<!--
SPDX-License-Identifier: Apache-2.0
SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements
-->

# Spark SQL

The syntax and statements of Spark SQL. [Functions](functions.md) and
[types and casts](types.md) have pages of their own, and [Spark coverage](README.md) says what the
statuses mean.

- Tables are registered with DataFusion's `CREATE EXTERNAL TABLE`. There is no Hive metastore or other
  catalog.
- Settings are DataFusion's and Ballista's (`SET datafusion.execution.enable_ansi_mode = false`), plus
  the `spark.*` options of datafusion-spark.

<!-- Written by tests/coverage/coverage.py. Do not edit by hand. -->

## Queries

| Feature | Status | Details |
|---|---|---|
| `WHERE`, `ORDER BY`, `LIMIT`, `OFFSET` | Same as Spark |  |
| `GROUP BY`, `HAVING` | Same as Spark |  |
| `GROUP BY ALL` | Same as Spark |  |
| `GROUP BY` an output position | Same as Spark |  |
| `ROLLUP` | Same as Spark |  |
| `CUBE` | Same as Spark |  |
| `GROUPING SETS` | Same as Spark |  |
| Aggregate `FILTER (WHERE ...)` | Same as Spark |  |
| `SELECT DISTINCT` | Same as Spark |  |
| `SELECT * EXCEPT` | Same as Spark |  |
| Alias used later in the same `SELECT` | Fails | Schema error: No field named a. Valid fields are emp.id, emp.name, emp.dept, emp.salary. |
| Common table expressions | Same as Spark |  |
| Recursive common table expressions | Same as Spark |  |
| `VALUES` as a table | Same as Spark |  |
| `VALUES` without parentheses | Fails | ParserError("Expected: (, found: 1 at Line: 1, Column: 8") |
| `UNION`, `INTERSECT`, `EXCEPT` | Same as Spark |  |
| `MINUS` | Fails | MINUS not implemented |
| `PIVOT` | Fails | Unsupported ast node Pivot { table: Derived { lateral: false, subquery: Query { with: None, body: Select(Select { select\_token: TokenWith... |
| `UNPIVOT` | Fails | Unsupported ast node Unpivot { table: Derived { lateral: false, subquery: Query { with: None, body: Select(Select { select\_token: TokenWi... |
| `TABLESAMPLE` | Same as Spark |  |
| `SORT BY`, `DISTRIBUTE BY` | Fails | SORT BY |
| Pipe syntax `\|>` | Fails | ParserError("Expected: SELECT, VALUES, or a subquery in the query body, found: FROM at Line: 1, Column: 1") |
| Hints | Same as Spark |  |

## Joins and subqueries

| Feature | Status | Details |
|---|---|---|
| `INNER`, `LEFT`, `RIGHT`, `FULL` joins | Same as Spark |  |
| `LEFT SEMI`, `LEFT ANTI` | Same as Spark |  |
| `JOIN ... USING`, `NATURAL JOIN` | Same as Spark |  |
| `CROSS JOIN` | Same as Spark |  |
| `LATERAL` subquery | Fails | Physical plan does not support logical expression OuterReferenceColumn(Field { name: "id", data\_type: Int32, nullable: true }, Column { r... |
| Scalar subquery | Same as Spark |  |
| Correlated scalar subquery | Same as Spark |  |
| `EXISTS`, `IN` | Same as Spark |  |
| `NOT IN` with a null | Same as Spark |  |

## Window functions

| Feature | Status | Details |
|---|---|---|
| `PARTITION BY`, `ORDER BY` | Different type | `decimal(20,0)`, Spark gives `int` |
| `ROWS` frame | Same as Spark |  |
| `RANGE` frame | Same as Spark |  |
| `avg` over a sliding frame | Fails | Aggregate can not be used as a sliding accumulator because `retract_batch` is not implemented: avg(emp.id) ORDER BY [emp.id ASC NULLS FIR... |
| Named `WINDOW` | Same as Spark |  |
| `IGNORE NULLS` | Same as Spark |  |

## Generators

| Feature | Status | Details |
|---|---|---|
| Generator in `FROM` | Same as Spark |  |
| Generator in the `SELECT` list | Missing | no function `explode` |
| `LATERAL VIEW` | Fails | LATERAL VIEWS |
| `LATERAL` join with a generator | Fails | Schema error: No field named nested.xs. |

## Expressions

| Feature | Status | Details |
|---|---|---|
| Literal suffixes `1L`, `1Y`, `3.0D`, `1.5BD` | Different type | `int`, Spark gives `tinyint` |
| Binary literals `X'1F'` | Same as Spark |  |
| Double-quoted strings | Same as Spark |  |
| Backslash escapes in strings | Different result | `a\tb`, Spark gives `a b` |
| Raw strings `r'\d'` | Fails | Schema error: No field named r. |
| `INTERVAL` arithmetic | Same as Spark |  |
| `DIV` | Fails | Operator DIV is not yet supported |
| `!`, `<=>` | Fails | Unsupported SQL unary operator BangNot |
| Bitwise `&`, `\|`, `^`, `~` | Fails | Unsupported SQL unary operator BitwiseNot |
| `CASE` | Same as Spark |  |
| `LIKE`, `ILIKE`, `RLIKE` | Fails | Unsupported ast node in sqltorel: RLike { negated: false, expr: Value(ValueWithSpan { value: SingleQuotedString("Ab"), span: Span(Locatio... |
| `LIKE ANY` | Fails | ANY in LIKE expression |
| `::` casts | Same as Spark |  |
| Lambdas | Missing | no function `transform` |
| Array index and map key `a[0]`, `m['k']` | Different result | `[NULL, 1]`, Spark gives `[10, 1]` |
| Struct field `s.a` | Same as Spark |  |
| `EXTRACT` | Same as Spark |  |
| Named arguments `f(x => 1)` | Missing | no function `mask` |
| Parameters | Fails | Placeholder ':a' was not provided a value for execution. |

## Statements

| Feature | Status | Details |
|---|---|---|
| `CREATE TEMPORARY VIEW` | Fails | Temporary views not supported |
| `CREATE TABLE ... USING` | Fails | Hive formats not supported: Some(HiveFormat { row\_format: None, serde\_properties: None, storage: Some(Using { format: Ident { value: "par... |
| `CREATE TABLE ... AS SELECT` | Fails | Hive formats not supported: Some(HiveFormat { row\_format: None, serde\_properties: None, storage: Some(Using { format: Ident { value: "par... |
| `INSERT INTO` | Fails | Hive formats not supported: Some(HiveFormat { row\_format: None, serde\_properties: None, storage: Some(Using { format: Ident { value: "par... |
| `INSERT OVERWRITE` | Fails | Hive formats not supported: Some(HiveFormat { row\_format: None, serde\_properties: None, storage: Some(Using { format: Ident { value: "par... |
| `DROP TABLE` | Fails | Hive formats not supported: Some(HiveFormat { row\_format: None, serde\_properties: None, storage: Some(Using { format: Ident { value: "par... |
| `CREATE DATABASE`, `USE` | Fails | Unsupported SQL statement: USE db\_one |
| `SHOW TABLES` | Fails | SHOW TABLES FILTER not supported |
| `DESCRIBE TABLE` | Fails | ParserError("Expected: end of statement, found: emp at Line: 1, Column: 16") |
| `SET spark.sql.*` | Fails | Invalid or Unsupported Configuration: Config value "sql" not found on SparkOptions |
| `CACHE TABLE` | Fails | Unsupported SQL statement: CACHE TABLE emp |
| `CREATE FUNCTION` with a SQL body | Fails | ParserError("Expected: an object type after CREATE, found: FUNCTION at Line: 1, Column: 18") |
| Session variables | Fails | ParserError("Expected: CURSOR, found: var\_a at Line: 1, Column: 18") |
| Query a file by path | Fails | table 'spark\_catalog.parquet.&lt;dir>/t' not found |

<!-- End of the part written by tests/coverage/coverage.py. -->
