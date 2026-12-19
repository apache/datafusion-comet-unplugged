<!--
SPDX-License-Identifier: Apache-2.0
SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements
-->

# A copy of datafusion-spark-sql

This crate is `crates/sql` of [apache/datafusion-spark#507], at commit
`60e45ec042c42d9a0e66d4ccd7121360dc1e6a32`. It is here until that pull request is merged and released.
Fixes belong there first. To see what differs, with a checkout of datafusion-spark at
that commit:

```shell
git diff --no-index <datafusion-spark>/crates/sql crates/sql
```

## Changes from upstream

- `Cargo.toml` gives versions itself instead of taking them from a workspace. `rustfmt.toml` is
  upstream's, so that `cargo fmt` leaves the copied code as it is.
- `+`, `-`, `*`, `/` and `%` are offered to the session's `ExprPlanner`s first, and `array[index]` calls
  `spark_array_item` if the session has it. This is how ANSI mode's overflow and index checks apply.
- `-x` calls `negative` if the session has it, which checks for overflow.
- `WITH RECURSIVE` is planned.
- `'it''s'` is a string with a quote in it, as in Spark 4.1.
- Columns without an alias have Spark's names, such as `count(1)` and `(1 + 2)`.
- `int(x)`, `double(x)`, `date(x)` and the other functions named after a type are casts.
- `ARRAY<DECIMAL>` and `ARRAY<DOUBLE>` together, as in the rows of a `VALUES`, are `ARRAY<DOUBLE>`.
- `stack` in an expression is an error. datafusion-spark's returns one array there, not rows.
- `SparkSql::create_logical_expr` plans one expression, for the strings of the DataFrame API.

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
