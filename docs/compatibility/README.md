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
| [Functions](functions.md) | 318 | 61 | 11 | 2 | 34 | 89 | 515 |
| [SQL syntax](sql.md) | 56 |  | 1 | 1 | 17 | 1 | 76 |
| [Types and casts](types.md) | 32 |  |  | 3 | 4 | 1 | 40 |
| [Spark Connect](spark-connect.md) | 37 |  | 1 | 1 | 18 |  | 57 |

## Comet's SQL file tests

Queries of the Comet plugin's [SQL file tests](https://datafusion.apache.org/comet/contributor-guide/sql-file-tests.html) that give Spark's answer, at Comet commit `d30f5a871f`.

| Tests | Pass | Total | |
|---|---|---|---|
| `expressions/aggregate` | 229 | 551 | 42% |
| `expressions/array` | 657 | 1055 | 62% |
| `expressions/bitwise` | 18 | 18 | 100% |
| `expressions/cast` | 146 | 321 | 45% |
| `expressions/conditional` | 151 | 214 | 71% |
| `expressions/csv` | 0 | 19 | 0% |
| `expressions/datetime` | 421 | 766 | 55% |
| `expressions/decimal` | 30 | 42 | 71% |
| `expressions/hash` | 30 | 32 | 94% |
| `expressions/json` | 8 | 11 | 73% |
| `expressions/map` | 172 | 292 | 59% |
| `expressions/math` | 252 | 309 | 82% |
| `expressions/misc` | 21 | 103 | 20% |
| `expressions/string` | 591 | 750 | 79% |
| `expressions/struct` | 9 | 28 | 32% |
| `expressions/url` | 100 | 115 | 87% |
| `expressions/window` | 24 | 24 | 100% |
| `expressions/xml` | 0 | 4 | 0% |
| `expressions/xpath` | 0 | 6 | 0% |
| `float_semantics` | 324 | 390 | 83% |
| `join` | 54 | 56 | 96% |
| `operators` | 62 | 92 | 67% |
| `windows` | 127 | 199 | 64% |
| **All** | 3426 | 5397 | 63% |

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
