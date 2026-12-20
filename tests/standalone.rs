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

/// The functions that `+` and `array[i]` are planned with must reach the executors.
#[tokio::test]
async fn executors_check_overflow_and_array_indexes() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("n.parquet");
    SessionContext::new()
        .sql(&format!(
            "COPY (SELECT arrow_cast(column1, 'Int32') AS a, make_array(5, 6) AS xs \
             FROM (VALUES (1), (2147483647))) TO '{}' STORED AS PARQUET",
            path.display()
        ))
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let ctx = comet_unplugged::standalone().await.unwrap();
    ctx.register_parquet("n", path.to_str().unwrap(), Default::default())
        .await
        .unwrap();
    let run = |sql: &'static str| {
        let ctx = ctx.clone();
        async move { ctx.sql(sql).await?.collect().await }
    };
    let batches = run("SELECT a - 1 AS b, max(xs[0]) AS x FROM n GROUP BY a - 1 ORDER BY b")
        .await
        .unwrap();
    assert_eq!(
        pretty_format_batches(&batches).unwrap().to_string(),
        [
            "+------------+---+",
            "| b          | x |",
            "+------------+---+",
            "| 0          | 5 |",
            "| 2147483646 | 5 |",
            "+------------+---+",
        ]
        .join("\n")
    );
    for (sql, error) in [
        (
            "SELECT a + CAST(1 AS INT) AS b, count(*) FROM n GROUP BY 1",
            "ARITHMETIC_OVERFLOW",
        ),
        ("SELECT max(xs[2]) FROM n", "INVALID_ARRAY_INDEX"),
    ] {
        let err = run(sql).await.unwrap_err().to_string();
        assert!(err.contains(error), "{sql}: {err}");
    }
}

#[tokio::test]
async fn executors_use_the_functions_of_this_project() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("t.parquet");
    let ctx = comet_unplugged::standalone().await.unwrap();
    ctx.sql(&format!(
        "COPY (SELECT column1 AS s, make_array(5, 6) AS xs, arrow_cast('NaN', 'Float64') AS x \
         FROM (VALUES ('ab'), ('cd'))) TO '{}' STORED AS PARQUET",
        path.display()
    ))
    .await
    .unwrap()
    .collect()
    .await
    .unwrap();
    ctx.register_parquet("t", path.to_str().unwrap(), Default::default())
        .await
        .unwrap();
    let sql =
        "SELECT -x = x AS nan, element_at(xs, -1) AS last, element_at(map(s, 1), 'ab') AS m, \
               left(s, -1) = '' AS l, count(*) AS n FROM t GROUP BY 1, 2, 3, 4 ORDER BY m";
    let plan = comet_unplugged::sql::plan_sql(&ctx.state(), sql)
        .await
        .unwrap();
    let batches = ctx
        .execute_logical_plan(plan)
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    assert_eq!(
        pretty_format_batches(&batches).unwrap().to_string(),
        [
            "+------+------+---+------+---+",
            "| nan  | last | m | l    | n |",
            "+------+------+---+------+---+",
            "| true | 6    |   | true | 1 |",
            "| true | 6    | 1 | true | 1 |",
            "+------+------+---+------+---+",
        ]
        .join("\n")
    );
}

#[tokio::test]
async fn executors_format_times_in_the_session_time_zone() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("t.parquet");
    let mut config = comet_unplugged::spark_session_config();
    config
        .options_mut()
        .set("datafusion.execution.time_zone", "America/New_York")
        .unwrap();
    let ctx = comet_unplugged::standalone_with_config(config)
        .await
        .unwrap();
    ctx.sql(&format!(
        "COPY (VALUES (0), (1720000000)) TO '{}' STORED AS PARQUET",
        path.display()
    ))
    .await
    .unwrap()
    .collect()
    .await
    .unwrap();
    ctx.register_parquet("t", path.to_str().unwrap(), Default::default())
        .await
        .unwrap();
    let sql = "SELECT from_unixtime(column1) AS a, date_format(DATE'2024-07-01', 'MMM z') AS b, \
               count(*) AS n FROM t GROUP BY 1, 2 ORDER BY 1";
    let plan = comet_unplugged::sql::plan_sql(&ctx.state(), sql)
        .await
        .unwrap();
    let batches = ctx
        .execute_logical_plan(plan)
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    assert_eq!(
        pretty_format_batches(&batches).unwrap().to_string(),
        [
            "+---------------------+---------+---+",
            "| a                   | b       | n |",
            "+---------------------+---------+---+",
            "| 1969-12-31 19:00:00 | Jul EDT | 1 |",
            "| 2024-07-03 05:46:40 | Jul EDT | 1 |",
            "+---------------------+---------+---+",
        ]
        .join("\n")
    );
}

/// Functions that take a lambda function are registered, and sent to the executors, apart from
/// the others.
#[tokio::test]
async fn executors_run_lambda_functions() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("l.parquet");
    SessionContext::new()
        .sql(&format!(
            "COPY (SELECT column1 AS k, column2 AS xs, column3 AS j FROM (VALUES \
             (1, [3, 1, 2], '{{\"a\":[1,2]}}'), (2, [1, NULL, 5], '{{\"a\":\"x\"}}'))) \
             TO '{}' STORED AS PARQUET",
            path.display()
        ))
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();

    let ctx = comet_unplugged::standalone().await.unwrap();
    ctx.sql(&format!(
        "CREATE EXTERNAL TABLE l STORED AS PARQUET LOCATION '{}'",
        path.display()
    ))
    .await
    .unwrap()
    .collect()
    .await
    .unwrap();

    // `k` is a column that the lambda function uses. The GROUP BY adds a shuffle.
    let plan = comet_unplugged::sql::plan_sql(
        &ctx.state(),
        "SELECT k, filter(xs, (x, i) -> x > k OR i = 0) AS f, sort_array(xs, false) AS s, \
         get_json_object(j, '$.a') AS a, count(*) AS n FROM l \
         GROUP BY k, filter(xs, (x, i) -> x > k OR i = 0), sort_array(xs, false), \
         get_json_object(j, '$.a') ORDER BY k",
    )
    .await
    .unwrap();
    let batches = ctx
        .execute_logical_plan(plan)
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    assert_eq!(
        pretty_format_batches(&batches).unwrap().to_string(),
        [
            "+---+--------+-----------+-------+---+",
            "| k | f      | s         | a     | n |",
            "+---+--------+-----------+-------+---+",
            "| 1 | [3, 2] | [3, 2, 1] | [1,2] | 1 |",
            "| 2 | [1, 5] | [5, 1, ]  | x     | 1 |",
            "+---+--------+-----------+-------+---+",
        ]
        .join("\n")
    );
}
