// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Spark SQL on Ballista, with the scheduler and an executor in this process.

use datafusion::arrow::util::pretty::pretty_format_batches;
use datafusion::prelude::SessionContext;

#[tokio::test]
async fn executors_run_spark_functions() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("t.parquet");
    SessionContext::new()
        .sql(&format!(
            "COPY (SELECT * FROM (VALUES (1, 'x', 'y'), (2, 'x', NULL), (3, 'z', 'w')) \
             AS t(k, a, b)) TO '{}' STORED AS PARQUET",
            path.display()
        ))
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();

    let ctx = comet_unplugged::standalone().await.unwrap();
    ctx.sql(&format!(
        "CREATE EXTERNAL TABLE t STORED AS PARQUET LOCATION '{}'",
        path.display()
    ))
    .await
    .unwrap()
    .collect()
    .await
    .unwrap();

    // The GROUP BY adds a shuffle, so the Spark functions run in a stage on the executor.
    let batches = ctx
        .sql(
            "SELECT concat(a, b) AS c, count(*) AS n, sha2(max(a), 256) AS h \
             FROM t GROUP BY concat(a, b) ORDER BY c",
        )
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    assert_eq!(
        pretty_format_batches(&batches).unwrap().to_string(),
        [
            "+----+---+------------------------------------------------------------------+",
            "| c  | n | h                                                                |",
            "+----+---+------------------------------------------------------------------+",
            "|    | 1 | 2d711642b726b04401627ca9fbac32f5c8530fb1903cc4db02258717921a4881 |",
            "| xy | 1 | 2d711642b726b04401627ca9fbac32f5c8530fb1903cc4db02258717921a4881 |",
            "| zw | 1 | 594e519ae499312b29433b7dd8a97ff068defcba9755b6d5d00e84c524d67b06 |",
            "+----+---+------------------------------------------------------------------+",
        ]
        .join("\n")
    );
    // datafusion-spark's base64 becomes a call of DataFusion's encode, which the executor must not
    // take for Spark's encode, whose second argument is a charset.
    let batches = ctx
        .sql("SELECT base64(a) AS b, count(*) AS n FROM t GROUP BY base64(a) ORDER BY b")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    assert_eq!(
        pretty_format_batches(&batches).unwrap().to_string(),
        [
            "+------+---+",
            "| b    | n |",
            "+------+---+",
            "| eA== | 2 |",
            "| eg== | 1 |",
            "+------+---+",
        ]
        .join("\n")
    );
}

#[tokio::test]
async fn pipelined_execution_runs_multi_stage_queries() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("t.parquet");
    SessionContext::new()
        .sql(&format!(
            "COPY (SELECT value % 3 AS k, value AS v FROM range(1000)) TO '{}' STORED AS PARQUET",
            path.display()
        ))
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();

    let config = comet_unplugged::pipelined(comet_unplugged::spark_session_config()).unwrap();
    let ctx = comet_unplugged::standalone_with_config(config)
        .await
        .unwrap();
    ctx.sql(&format!(
        "CREATE EXTERNAL TABLE t STORED AS PARQUET LOCATION '{}'",
        path.display()
    ))
    .await
    .unwrap()
    .collect()
    .await
    .unwrap();

    // The GROUP BY and ORDER BY make three stages, whose batches stream from one to the next.
    let batches = ctx
        .sql("SELECT k, count(*) AS n, sum(v) AS s FROM t GROUP BY k ORDER BY k")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    assert_eq!(
        pretty_format_batches(&batches).unwrap().to_string(),
        [
            "+---+-----+--------+",
            "| k | n   | s      |",
            "+---+-----+--------+",
            "| 0 | 334 | 166833 |",
            "| 1 | 333 | 166167 |",
            "| 2 | 333 | 166500 |",
            "+---+-----+--------+",
        ]
        .join("\n")
    );
}
