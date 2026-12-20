<!--
SPDX-License-Identifier: Apache-2.0
SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements
-->

# Types and casts

Spark's data types, the conversions between them, and ANSI mode. [Spark coverage](README.md) says what
the statuses mean.

Literals have Spark's types, so `SELECT 1` is an `int`. Types are mostly coerced by DataFusion's rules, and
casts are DataFusion's where those are the same as Spark's, and else those of `src/cast.rs`.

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
| `TIMESTAMP` | Same as Spark |  |
| `TIMESTAMP_NTZ` | Same as Spark |  |
| `TIME` | Same as Spark |  |
| `INTERVAL DAY TO SECOND` | Same as Spark |  |
| `INTERVAL YEAR TO MONTH` | Different result | `1 years 2 mons`, Spark gives `INTERVAL '1-2' YEAR TO MONTH` |
| `ARRAY` | Same as Spark |  |
| `MAP` | Same as Spark |  |
| `STRUCT` | Same as Spark |  |
| `VARIANT` | Missing | no function `parse_json` |
| `NULL` | Same as Spark |  |

## Type coercion

| Feature | Status | Details |
|---|---|---|
| String and number | Same as Spark |  |
| String and date | Same as Spark |  |
| Integers of different widths | Same as Spark |  |
| Decimal arithmetic | Same as Spark |  |
| Integer division | Same as Spark |  |
| `UNION` of different types | Same as Spark |  |
| `coalesce` of different types | Same as Spark |  |
| `sum` of integers and decimals | Fails | Schema error: Schema contains duplicate unqualified field name "sum(emp.id)" |

## Casts

| Feature | Status | Details |
|---|---|---|
| String to numbers | Same as Spark |  |
| String to date and timestamp | Same as Spark |  |
| String to boolean | Same as Spark |  |
| Double to string | Same as Spark |  |
| Timestamp to string | Same as Spark |  |
| Array and struct to string | Same as Spark |  |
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
