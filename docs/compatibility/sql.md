<!--
SPDX-License-Identifier: Apache-2.0
SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements
-->

# Differences from Spark SQL

- Tables are registered with DataFusion's `CREATE EXTERNAL TABLE`. Spark's `CREATE TABLE ... USING` is
  not supported, and there is no Hive metastore or other catalog.
- Type coercion and casts are DataFusion's where datafusion-spark does not yet implement Spark's.
- Functions that datafusion-spark does not implement are DataFusion's, when DataFusion has a function
  of that name.
- DataFusion's other names for a function that datafusion-spark implements are not available, such as
  `array_has` and `list_has` for `array_contains`, or `datetrunc` for `date_trunc`.
- Settings are DataFusion's and Ballista's (`SET datafusion.execution.enable_ansi_mode = false`), plus
  the `spark.*` options of datafusion-spark. Spark's own settings, such as `spark.sql.ansi.enabled`, are
  not recognized.
