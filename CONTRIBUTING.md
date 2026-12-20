<!--
SPDX-License-Identifier: Apache-2.0
SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements
-->

# Contributing to Comet Unplugged

## Building and testing

The build needs the protobuf compiler, `protoc`. CI runs these checks:

```shell
cargo fmt --all -- --check
cargo clippy --all-targets -- -D warnings
cargo test
```

`cargo test --workspace --all-features` also tests `crates/sql`, the [copy](crates/sql/VENDORED.md) of
datafusion-spark-sql, and `crates/functions`, the [functions](crates/functions/VENDORED.md) that are in pull
requests to datafusion-spark. CI does not.

## Comparing with Spark

`tests/coverage/coverage.py` runs queries on `comet-connect`, and compares the rows and their types with
Spark's answers. It writes the tables in [`docs/compatibility/`](docs/compatibility/README.md). It is run
locally, not in CI, and has three suites:

- The examples in the documentation of Spark's built-in functions.
- The SQL, type and DataFrame features listed in `tests/coverage/features.py`.
- The [SQL file tests] of the Comet plugin, read from a Comet checkout.

The commands use [uv](https://docs.astral.sh/uv/) to get PySpark. To see what a change did:

```shell
cargo build --bin comet-connect
uv run --python 3.12 --with pyspark-client==4.1.1 --with 'pandas<3' --with setuptools \
  tests/coverage/coverage.py run
```

It prints what got better or worse since the last update, and exits with 1 if something got worse.
`tests/coverage/details.json` says why each query fails. Add `--update` to write the statuses and the
tables.

Spark's answers to the first two suites are in the repository. Record them again after changing
`features.py`. This runs Spark, so it needs Java 17:

```shell
uv run --python 3.12 --with 'pyspark[connect]==4.1.1' --with 'pandas<3' --with setuptools \
  tests/coverage/coverage.py record
```

The answers to Comet's tests are too large for the repository. Without them, `run` skips those tests and
keeps their last counts. Record them once with `record --comet <comet-checkout>`, which takes a few
minutes.

[SQL file tests]: https://datafusion.apache.org/comet/contributor-guide/sql-file-tests.html

## Testing with PySpark

`tests/pyspark/smoke.py` runs a set of DataFrame and SQL operations against a
[`comet-connect`](docs/user-guide/spark-connect.md) server, and `tests/pyspark/parity.sh` runs
PySpark's own Spark Connect test suites against one. The suites of PySpark 4.1 need pandas 2: some
of their helpers do not import with pandas 3. The comments at the top of `parity.sh` say how to set
it up, and `tests/pyspark/summarize.py` summarizes its results.

## License headers

Every source file starts with the Apache license header in SPDX form, which CI checks with
[HawkEye](https://github.com/korandoru/hawkeye) 7. `hawkeye format` adds it to new files.

## Documentation

Documentation is Markdown in [`docs/`](docs/README.md), read on GitHub.

- Keep the top-level README short. A new feature gets at most one line there, with a link to its page
  in `docs/`.
- When a change adds support for something in Spark, or finds a difference from Spark, run the
  [comparison with Spark](#comparing-with-spark) with `--update` in the same pull request.
  [CLAUDE.md](CLAUDE.md) has the steps, for people and for coding agents.
- Link between pages with relative links.
