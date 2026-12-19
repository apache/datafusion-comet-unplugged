<!--
SPDX-License-Identifier: Apache-2.0
SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements
-->

# Comet Unplugged documentation

Start with [CONTRIBUTING.md](../CONTRIBUTING.md) to build and test the project.

## Compatibility

What works, what does not, and where results differ from Spark's.

- [Spark coverage](compatibility/README.md): a summary, and how it is measured
- [Functions](compatibility/functions.md)
- [Spark SQL](compatibility/sql.md)
- [Types and casts](compatibility/types.md)
- [Spark Connect](compatibility/spark-connect.md)

The [roadmap](roadmap.md) says what comes next.

## User guide

- [Running](user-guide/running.md): the scheduler, executors, `comet-sql` and the Rust API
- [Pipelined execution](user-guide/pipelined-execution.md)
- [Spark Connect](user-guide/spark-connect.md): running PySpark against `comet-connect`

## Benchmarks

- [TPC-H SF1000](benchmarks/tpch-sf1000.md): time and memory compared with Spark and Comet
