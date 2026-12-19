<!--
SPDX-License-Identifier: Apache-2.0
SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements
-->

# Types and casts

Spark's data types, the conversions between them, and ANSI mode. [Spark coverage](README.md) says what
the statuses mean.

Literals have Spark's types, so `SELECT 1` is an `int`. Types are coerced by DataFusion's rules, and
casts are DataFusion's where datafusion-spark does not implement Spark's yet.

<!-- Written by tests/coverage/coverage.py. Do not edit by hand. -->

## Data types

| Feature | Status | Details |
|---|---|---|
| `BOOLEAN` | Same as Spark |  |
| `TINYINT`, `SMALLINT`, `INT`, `BIGINT` | Same as Spark |  |
| `FLOAT`, `DOUBLE` | Same as Spark |  |
| `DECIMAL` | Same as Spark |  |
| `STRING` | Same as Spark |  |
| `CHAR`, `VARCHAR` | Same as Spark |  |
| `BINARY` | Same as Spark |  |
| `DATE` | Same as Spark |  |
| `TIMESTAMP` | Different type | `timestamp_ntz`, Spark gives `timestamp` |
| `TIMESTAMP_NTZ` | Fails | Unsupported SQL type TIMESTAMP\_NTZ |
| `TIME` | Same as Spark |  |
| `INTERVAL DAY TO SECOND` | Fails | Unsupported Interval Expression with last\_field Some(Second) |
| `INTERVAL YEAR TO MONTH` | Fails | Unsupported Interval Expression with last\_field Some(Month) |
| `ARRAY` | Same as Spark |  |
| `MAP` | Same as Spark |  |
| `STRUCT` | Same as Spark |  |
| `VARIANT` | Missing | no function `parse_json` |
| `NULL` | Same as Spark |  |

## Type coercion

| Feature | Status | Details |
|---|---|---|
| String and number | Fails | Cannot coerce arithmetic expression Utf8 + Int32 to valid types |
| String and date | Same as Spark |  |
| Integers of different widths | Same as Spark |  |
| Decimal arithmetic | Different type | `double`, Spark gives `decimal(4,2)` |
| Integer division | Same as Spark |  |
| `UNION` of different types | Different type | `double`, Spark gives `decimal(11,1)` |
| `coalesce` of different types | Different type | `double`, Spark gives `decimal(11,1)` |
| `sum` of integers and decimals | Fails | Schema error: Schema contains duplicate unqualified field name "sum(emp.id)" |

## Casts

| Feature | Status | Details |
|---|---|---|
| String to numbers | Same as Spark |  |
| String to date and timestamp | Fails | Optimizer rule 'simplify\_expressions' failed caused by Failed to cast field 'lit' from Utf8 to Timestamp(ns) caused by Arrow error: Parse... |
| String to boolean | Same as Spark |  |
| Double to string | Different result | `[1.0, 10000000000.0]`, Spark gives `[1.0, 1.0E10]` |
| Timestamp to string | Different result | `2024-01-31T01:02:03.100`, Spark gives `2024-01-31 01:02:03.1` |
| Array and struct to string | Fails | Optimizer rule 'simplify\_expressions' failed caused by This feature is not implemented: Unsupported CAST from Struct("a": Int32) to Utf8 |
| `try_cast` | Same as Spark |  |

## ANSI mode

| Feature | Status | Details |
|---|---|---|
| Integer overflow is an error | Same as Spark |  |
| Division by zero is an error | Same as Spark |  |
| Invalid cast is an error | Same as Spark |  |
| Array index out of bounds is an error | Same as Spark |  |

## Ordering and nulls

| Feature | Status | Details |
|---|---|---|
| Nulls first when ascending | Same as Spark |  |
| Nulls last when descending | Same as Spark |  |
| `NaN` equals `NaN` | Same as Spark |  |

<!-- End of the part written by tests/coverage/coverage.py. -->
