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
- When a change adds support for something in Spark, or finds a difference from Spark, update the
  page in `docs/compatibility/` in the same pull request.
- Link between pages with relative links.
