<!--
SPDX-License-Identifier: Apache-2.0
SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements
-->

# Running

Build the binaries with `cargo build --release`.

Start a scheduler and one or more executors. They take the same options as Ballista's
`ballista-scheduler` and `ballista-executor` (see `--help`):

```shell
target/release/comet-scheduler
target/release/comet-executor --scheduler-host localhost
```

Run SQL with `comet-sql`, from `--command`, `--file` or stdin:

```shell
target/release/comet-sql --scheduler df://localhost:50050 \
  -c "CREATE EXTERNAL TABLE t STORED AS PARQUET LOCATION '/data/t'" \
  -c "SELECT concat(a, b), count(*) FROM t GROUP BY 1"
```

Without `--scheduler`, `comet-sql` starts a scheduler and an executor in its own process.

A Rust application gets the same session from `comet_unplugged::remote` or `comet_unplugged::standalone`.
`comet_unplugged::sql::plan_sql` plans a statement as Spark SQL. `SessionContext::sql` uses DataFusion's
planner.

See also [pipelined execution](pipelined-execution.md), [Spark Connect](spark-connect.md) and the
[differences from Spark](../compatibility/sql.md).
