<!--
SPDX-License-Identifier: Apache-2.0
SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements
-->

# A copy of datafusion-spark-sql

This crate is `crates/sql` of [apache/datafusion-spark#507], at commit
`854d7fa51be5ed270cb1c6519e6feb55554c0515`. It is here until that pull request is merged and released.
Fixes belong there first. To see what differs, with a checkout of datafusion-spark at
that commit:

```shell
git diff --no-index <datafusion-spark>/crates/sql crates/sql
```

## Changes from upstream

- `Cargo.toml` gives versions itself instead of taking them from a workspace. `rustfmt.toml` is
  upstream's, so that `cargo fmt` leaves the copied code as it is.
- `array[index]` calls `spark_array_item` if the session has it, which checks the index in ANSI mode.
- A call with a lambda function tries the higher-order functions first, so that `array_sort` can be one and
  a scalar function too.
- `PlannerExtension` has `has_function` and `plan_function`, with which `src/expand.rs` plans functions as
  other expressions.
- `PIVOT` and `UNPIVOT` are planned in part here and in part by `PlannerExtension`, and can follow `|>`. In the
  AST they no longer hold the table, so that the pipe operators share them.
- The name of an aggregate with a `FILTER` is Spark's, and that of `from_csv` without its schema.
- `SELECT column.*` gives the fields of a struct.
- `map[key]` calls `element_at` if the session has it, whose key can be any expression.
- `DIV` by zero is `NULL` without ANSI mode.
- A literal `INTERVAL DAY` is marked in its metadata, as a date plus days is a date and not a timestamp.
  Strings and numbers are cast to intervals of days and less here, and not by Arrow.
- `ORDER BY` looks names up in the select list before the input, also inside an expression. `HAVING` does so
  for names that are not in `GROUP BY`.
- A `DATE` with a timestamp becomes the type of the timestamp. `planner::coercion` is public, so that Spark
  Connect widens operands in the same way.
- `timediff`, like `timestampdiff`, takes its unit without quotes.

## Known gaps

- `FROM a, b JOIN c` joins `b` and `c` first, which can return wrong rows ([datafusion-spark#520]).
- A join in parentheses that starts with a subquery does not parse ([datafusion-spark#521]).

## Taking a newer version

1. Copy upstream's `crates/sql` over this directory, except `Cargo.toml`, `rustfmt.toml` and this file.
2. Apply the changes above that upstream does not have, and update the commit and the lists here.
3. Run `cargo test --workspace --all-features`, then the coverage suite, as [CLAUDE.md] says.

## Removing it

When a release of datafusion-spark-sql has these changes, delete the directory and the `[workspace]`
members in the root `Cargo.toml`, and depend on the release.

[apache/datafusion-spark#507]: https://github.com/apache/datafusion-spark/pull/507
[datafusion-spark#520]: https://github.com/apache/datafusion-spark/issues/520
[datafusion-spark#521]: https://github.com/apache/datafusion-spark/issues/521
[CLAUDE.md]: ../../CLAUDE.md
