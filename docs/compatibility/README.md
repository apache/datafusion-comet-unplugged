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
| [Functions](functions.md) | 365 | 52 | 5 |  | 33 | 60 | 515 |
| [SQL syntax](sql.md) | 65 |  |  | 1 | 12 |  | 78 |
| [Types and casts](types.md) | 38 |  |  |  | 1 | 1 | 40 |
| [Spark Connect](spark-connect.md) | 41 |  | 1 | 1 | 17 |  | 60 |

## Comet's SQL file tests

Queries of the Comet plugin's [SQL file tests](https://datafusion.apache.org/comet/contributor-guide/sql-file-tests.html) that give Spark's answer, at Comet commit `d30f5a871f`.

| Tests | Pass | Total | |
|---|---|---|---|
| `expressions/aggregate` | 444 | 551 | 81% |
| `expressions/array` | 860 | 1055 | 82% |
| `expressions/bitwise` | 18 | 18 | 100% |
| `expressions/cast` | 288 | 321 | 90% |
| `expressions/conditional` | 163 | 214 | 76% |
| `expressions/csv` | 19 | 19 | 100% |
| `expressions/datetime` | 481 | 766 | 63% |
| `expressions/decimal` | 30 | 42 | 71% |
| `expressions/hash` | 30 | 32 | 94% |
| `expressions/json` | 11 | 11 | 100% |
| `expressions/map` | 232 | 292 | 79% |
| `expressions/math` | 270 | 309 | 87% |
| `expressions/misc` | 47 | 103 | 46% |
| `expressions/string` | 594 | 750 | 79% |
| `expressions/struct` | 26 | 28 | 93% |
| `expressions/url` | 100 | 115 | 87% |
| `expressions/window` | 24 | 24 | 100% |
| `expressions/xml` | 0 | 4 | 0% |
| `expressions/xpath` | 0 | 6 | 0% |
| `float_semantics` | 342 | 390 | 88% |
| `join` | 54 | 56 | 96% |
| `operators` | 74 | 92 | 80% |
| `windows` | 149 | 199 | 75% |
| **All** | 4256 | 5397 | 79% |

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
