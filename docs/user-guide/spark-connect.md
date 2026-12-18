<!--
SPDX-License-Identifier: Apache-2.0
SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements
-->

# Spark Connect

`comet-connect` serves the [Spark Connect] protocol of Spark 4.1, so PySpark and other Spark Connect
clients can run queries on a `comet-scheduler`:

```shell
target/release/comet-connect --scheduler df://localhost:50050
```

Without `--scheduler`, queries run on DataFusion in the `comet-connect` process, without Ballista.
Clients connect to port 15002, Spark's default:

```python
from pyspark.sql import SparkSession
spark = SparkSession.builder.remote("sc://localhost:15002").getOrCreate()
spark.read.parquet("/data/t").groupBy("a").count().show()
```

The pure client package, `pyspark-client`, is enough: it needs no JVM.

This is a proof of concept. See [Spark Connect compatibility](../compatibility/spark-connect.md) for
what it supports.

[Spark Connect]: https://spark.apache.org/docs/latest/spark-connect-overview.html
