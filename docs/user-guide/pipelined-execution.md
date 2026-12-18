<!--
SPDX-License-Identifier: Apache-2.0
SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements
-->

# Pipelined execution

By default, Ballista runs a query's stages one after another, and each stage writes its output to
shuffle files that the next stage reads. In Ballista's pipelined execution mode, which is
experimental, every task of a query starts at once and record batches stream from one stage to the
next over Arrow Flight, as in Trino. Queries can return sooner, but:

- A failed task fails the query instead of being retried.
- A query waits until the cluster has free slots for all the tasks of its widest stage at once.

The scheduler only runs pipelined queries when it pushes tasks to executors, so start the
scheduler and the executors with the `push-staged` policy:

```shell
target/release/comet-scheduler --scheduler-policy push-staged
target/release/comet-executor --scheduler-host localhost --task-scheduling-policy push-staged
```

Then pass `--pipelined` to `comet-sql` or `comet-connect`, or `SET ballista.execution.mode =
pipelined` in a session. A scheduler that pulls tasks fails a pipelined query with an error that
says so. Without `--scheduler`, `comet-sql --pipelined` starts its scheduler and executor with
`push-staged` itself. There, `SET` comes too late: the scheduler in the process keeps the settings
the session started with.

In Rust, pass `comet_unplugged::pipelined(comet_unplugged::spark_session_config())?` to
`comet_unplugged::remote_with_config` or `comet_unplugged::standalone_with_config`.
