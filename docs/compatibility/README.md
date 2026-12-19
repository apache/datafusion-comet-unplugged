<!--
SPDX-License-Identifier: Apache-2.0
SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements
-->

# Spark coverage

How much of Spark works on Comet Unplugged. The tables on these pages are measured, not written by
hand: [`tests/coverage`](../../CONTRIBUTING.md#comparing-with-spark) runs each query on Spark and on
`comet-connect`, and compares the answers.

<!-- Written by tests/coverage/coverage.py. Do not edit by hand. -->

Measured with datafusion-spark 56.1.0, DataFusion 56.0.0 and Ballista 56.0.0, against Spark 4.1.1.

| | Same as Spark | Partly | Different type | Different result | Fails | Missing | Total |
|---|---|---|---|---|---|---|---|
| [Functions](functions.md) | 204 | 51 | 20 | 4 | 62 | 174 | 515 |
| [SQL syntax](sql.md) | 38 |  | 1 | 1 | 32 | 3 | 75 |
| [Types and casts](types.md) | 26 |  | 4 | 2 | 7 | 1 | 40 |
| [Spark Connect](spark-connect.md) | 36 |  | 1 | 1 | 19 |  | 57 |

## Comet's SQL file tests

Queries of the Comet plugin's [SQL file tests](https://datafusion.apache.org/comet/contributor-guide/sql-file-tests.html) that give Spark's answer, at Comet commit `d30f5a871f`.

| Tests | Pass | Total | |
|---|---|---|---|
| `expressions/aggregate` | 154 | 551 | 28% |
| `expressions/array` | 333 | 1055 | 32% |
| `expressions/bitwise` | 17 | 18 | 94% |
| `expressions/cast` | 101 | 321 | 31% |
| `expressions/conditional` | 96 | 214 | 45% |
| `expressions/csv` | 0 | 19 | 0% |
| `expressions/datetime` | 123 | 766 | 16% |
| `expressions/decimal` | 12 | 42 | 29% |
| `expressions/hash` | 21 | 32 | 66% |
| `expressions/json` | 7 | 11 | 64% |
| `expressions/map` | 81 | 292 | 28% |
| `expressions/math` | 166 | 309 | 54% |
| `expressions/misc` | 17 | 103 | 17% |
| `expressions/string` | 335 | 750 | 45% |
| `expressions/struct` | 7 | 28 | 25% |
| `expressions/url` | 98 | 115 | 85% |
| `expressions/window` | 24 | 24 | 100% |
| `expressions/xml` | 0 | 4 | 0% |
| `expressions/xpath` | 0 | 6 | 0% |
| `float_semantics` | 0 | 390 | 0% |
| `join` | 54 | 56 | 96% |
| `operators` | 34 | 92 | 37% |
| `windows` | 96 | 199 | 48% |
| **All** | 1776 | 5397 | 33% |

<!-- End of the part written by tests/coverage/coverage.py. -->

## What the statuses mean

| Status | Meaning |
|---|---|
| Same as Spark | The rows and their types are Spark's, or both give an error. |
| Partly | Some of the function's examples give Spark's answer. |
| Different type | The values are Spark's, but a column has another type. |
| Different result | It runs, and gives another answer, or an answer where Spark gives an error. |
| Fails | It gives an error where Spark gives an answer. |
| Missing | There is no function of that name. |

What they do not show:

- A function is checked only with the examples in Spark's documentation. "Same as Spark" does not mean
  that every type, null and edge case is right. Comet's SQL file tests check more of those.
- The text of errors and the names of columns are not compared.
- Functions whose answer changes from run to run, such as `rand` and `now`, are compared by type.
- The queries run in one `comet-connect` process, without a Ballista cluster.
- `avro`, `protobuf` and geospatial functions are left out, because a default Spark 4.1 cannot run
  their examples either.
