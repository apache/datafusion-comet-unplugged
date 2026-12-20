<!--
SPDX-License-Identifier: Apache-2.0
SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements
-->

# Comet Unplugged

Read [CONTRIBUTING.md](CONTRIBUTING.md) for how to build and test, and [docs/README.md](docs/README.md)
for the documentation. This file covers how to keep the Spark coverage documentation true.

## What is generated

`tests/coverage/coverage.py` compares `comet-connect` with Spark's recorded answers. With `--update` it
writes:

- `tests/coverage/status.json`, the statuses that the next run is compared with.
- The part between the two `coverage.py` comments in `README.md`, `functions.md`, `sql.md`, `types.md` and
  `spark-connect.md`, in `docs/compatibility/`.

Never edit those by hand, and never change a status to what it should be. If a status looks wrong, run
the query on both engines, then fix the code or the comparison in `coverage.py`. The text outside the
comments is written by hand.

The commands are in CONTRIBUTING.md, under "Comparing with Spark". Build `comet-connect` first: the suite
runs the binary in `target/debug`, and an old one gives the old statuses.

## The copies of code from datafusion-spark

`crates/sql` is copied from a pull request to datafusion-spark. Prefer to change `src/`. When a change to
the copy is needed, keep it small, test it in `crates/sql/tests`, and add it to the list in
[crates/sql/VENDORED.md](crates/sql/VENDORED.md).

New functions go in `src`, not in a pull request to datafusion-spark. They move there later, when asked.
`crates/functions` has functions that are in pull requests to datafusion-spark. Its files are the same as
there. Change them there first, then copy them, as [crates/functions/VENDORED.md](crates/functions/VENDORED.md)
says.

## After adding or fixing a function, or other SQL or DataFrame support

1. Run the suite without `--update`. It lists what got better and what got worse. The function should be
   under "Better". `tests/coverage/details.json` says why each failing example and query fails.
2. Look into everything under "Worse" before going on. A function registered in `src`, or as an
   alias in `src/lib.rs`, can shadow another one.
3. If no feature in `tests/coverage/features.py` covers the change, add one, and record Spark's answer. Do
   not write the answer by hand. For the edge cases of a function, add lines to `tests/functions.txt`, with
   the answers of Spark.
4. Run with `--update`, and commit `status.json` and the pages with the code.
5. Read the text by hand in the page of `docs/compatibility/` for claims that are no longer true, and
   remove what is done from `docs/roadmap.md`.

## After a new version of datafusion-spark, DataFusion or Ballista

1. Run the suite on `main` first, so that the changes you see come from the new version.
2. Update `Cargo.toml` and `Cargo.lock`, build, and run the suite, with Comet's SQL file tests.
3. Look for what this project no longer needs: a function in `src` or
   `crates/functions`, an alias in `src/lib.rs` or
   a change in [crates/sql/VENDORED.md](crates/sql/VENDORED.md) that the new version has. Remove it, and
   check that the statuses stay. Once datafusion-spark-sql is released, remove `crates/sql` itself.
4. Treat each entry under "Worse" as a regression: fix it, or report it upstream and say so in the pull
   request.
5. Run with `--update`. The versions in `docs/compatibility/README.md` come from `Cargo.lock`.
6. Put the changes in status in the pull request, and update the counts and their date in
   `docs/roadmap.md`.

## After a new version of Spark or of Comet's tests

Record the answers again, then run with `--update`. Change the PySpark version in the commands of
CONTRIBUTING.md, the version in the text of `docs/compatibility/`, and for a new minor version of Spark,
`parse_comet_file` in `coverage.py`.
