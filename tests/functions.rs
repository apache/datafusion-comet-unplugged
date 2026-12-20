// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Calls of Spark's functions, and the answers of Spark to them, from `tests/functions.txt`.

use std::sync::Arc;

use comet_unplugged::sql::plan_sql;
use comet_unplugged::{spark_session_config, spark_session_state, standalone};
use datafusion::arrow::array::Array;
use datafusion::arrow::util::display::array_value_to_string;
use datafusion::dataframe::DataFrameWriteOptions;
use datafusion::error::Result;
use datafusion::prelude::{ParquetReadOptions, SessionContext};

/// The value of `expression`, or `ERROR`.
async fn evaluate(ctx: &SessionContext, expression: &str) -> String {
    let run = async {
        let plan = plan_sql(&ctx.state(), &format!("SELECT {expression}")).await?;
        let batches = ctx.execute_logical_plan(plan).await?.collect().await?;
        let values = Arc::clone(batches[0].column(0));
        if values.logical_null_count() > 0 {
            return Ok("NULL".to_string());
        }
        Ok(array_value_to_string(&values, 0)?)
    };
    let result: Result<String> = run.await;
    result.unwrap_or_else(|_| "ERROR".to_string())
}

#[tokio::test]
async fn functions_return_what_spark_returns() {
    let mut config = spark_session_config();
    let options = config.options_mut();
    options
        .set("datafusion.execution.time_zone", "UTC")
        .unwrap();
    let ctx = SessionContext::new_with_state(spark_session_state(config).unwrap());
    let mut wrong = vec![];
    for line in include_str!("functions.txt").lines() {
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let (expression, answer) = line.split_once(" => ").unwrap();
        let ours = evaluate(&ctx, expression).await;
        if ours != answer {
            wrong.push(format!("{expression} => {ours}, and not {answer}"));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// Executors look functions up by name, so each module has to be registered with them.
#[tokio::test]
async fn executors_run_functions() {
    let ctx = standalone().await.unwrap();
    for (expression, answer) in [
        ("sum(aggregate(sequence(1, a), 0, (s, x) -> s + x))", "10"),
        ("max(regexp_extract(concat('n', a), '([0-9]+)'))", "3"),
        ("max(unix_timestamp(concat('197', a), 'yyyy'))", "94694400"),
        ("max(try_add(2147483645, a))", "2147483647"),
        (
            "sum(datediff(DATE '2024-01-01' + CAST(a AS INTERVAL DAY), DATE '2024-01-01'))",
            "6",
        ),
        (
            "max(date_add(DATE '2024-01-01', a) - INTERVAL 1 DAY)",
            "2024-01-03",
        ),
        ("max(size(map_concat(map(a, 1), map(-a, 2))))", "2"),
        ("max(mask(concat('A', a)))", "Xn"),
        ("max_by(a, -a)", "1"),
        ("percentile(a, 0.75)", "2.5"),
        ("count_if(a > 1)", "2"),
        ("mode(a % 2)", "1"),
        ("round(skewness(a * a), 3)", "0.295"),
        ("last(a, true) - first(a)", "2"),
        ("sum(a)", "6"),
        ("max(CAST(concat(a, '.5') AS DECIMAL(3, 1)))", "3.5"),
        ("max(CAST(array(a * 1.5D) AS STRING))", "[4.5]"),
        (
            "max(CAST(INTERVAL '1' DAY * a AS STRING))",
            "INTERVAL '3 00:00:00' DAY TO SECOND",
        ),
        (
            "max(timestampdiff(DAY, TIMESTAMP'2024-01-01 00:00:00', TIMESTAMP'2024-01-03 00:00:00') * a)",
            "6",
        ),
        (
            "max(to_csv(named_struct('a', concat(a, ','), 'b', a), map('sep', ',')))",
            "\"3,\",3",
        ),
        (
            "sum(from_csv(concat(a, ',x'), 'n INT, s STRING').n)",
            "6",
        ),
        (
            "sum(from_json(to_json(named_struct('n', a)), 'n INT').n)",
            "6",
        ),
        (
            "max(json_array_length(to_json(array(a, a))) + size(json_object_keys('{\"a\":1}')))",
            "3",
        ),
        ("sum(a + 9223372036854775803)", "ERROR"),
        (
            "max(make_timestamp(1970 + a, 1, 1, 0, 0, 0))",
            "1973-01-01T00:00:00Z",
        ),
    ] {
        let sql = format!("{expression} FROM VALUES (1), (2), (3) t(a)");
        assert_eq!(evaluate(&ctx, &sql).await, answer, "{expression}");
    }
}

/// DataFusion moves an expression over another input without changing the indexes of the variables
/// of its lambda functions (apache/datafusion#24372).
#[tokio::test]
async fn lambda_functions_survive_the_optimizer() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("t.parquet");
    let ctx = standalone().await.unwrap();
    for sql in [
        format!(
            "COPY (SELECT * FROM VALUES (1, 'a', array(1, 2)), (2, 'b', array(3)) t(id, s, xs)) TO \
             '{}' STORED AS PARQUET",
            path.display()
        ),
        format!(
            "CREATE EXTERNAL TABLE t STORED AS PARQUET LOCATION '{}'",
            path.display()
        ),
    ] {
        let plan = plan_sql(&ctx.state(), &sql).await.unwrap();
        let result = ctx.execute_logical_plan(plan).await.unwrap();
        result.collect().await.unwrap();
    }
    for (query, answer) in [
        (
            "sum(size(transform(xs, x -> x + 1))) FROM (SELECT xs, id FROM t)",
            "3",
        ),
        (
            "transform(xs, x -> transform(xs, y -> x * y + id)) FROM (SELECT xs, id FROM t) \
             WHERE id = 2",
            "[[11]]",
        ),
        ("s FROM t WHERE exists(xs, x -> x > id + 0 AND x = 3)", "b"),
    ] {
        assert_eq!(evaluate(&ctx, query).await, answer, "{query}");
    }
}

/// Without ANSI mode, a sum wraps.
#[tokio::test]
async fn sums_wrap_without_ansi_mode() {
    let mut config = spark_session_config();
    config.options_mut().execution.enable_ansi_mode = false;
    let ctx = SessionContext::new_with_state(spark_session_state(config).unwrap());
    let values = "FROM VALUES (9223372036854775807L), (1L) t(a)";
    for sum in ["sum(a)", "sum(a) OVER ()"] {
        let sql = format!("{sum} {values}");
        assert_eq!(evaluate(&ctx, &sql).await, "-9223372036854775808", "{sum}");
    }
}

/// Without ANSI mode, a cast that is not valid gives NULL or wraps.
#[tokio::test]
async fn casts_without_ansi_mode() {
    let mut config = spark_session_config();
    config.options_mut().execution.enable_ansi_mode = false;
    let ctx = SessionContext::new_with_state(spark_session_state(config).unwrap());
    for (expression, answer) in [
        ("CAST('a' AS INT)", "NULL"),
        ("CAST('1.5' AS INT)", "1"),
        ("CAST(300 AS TINYINT)", "44"),
        ("CAST(1e10D AS INT)", "2147483647"),
        ("CAST(1e10D AS SMALLINT)", "-1"),
        ("CAST(1234.5 AS DECIMAL(5, 2))", "NULL"),
        (
            "CAST(CAST(0.0000001 AS DECIMAL(10, 8)) AS STRING)",
            "1.0E-7",
        ),
        ("CAST(DATE'2024-01-02' AS INT)", "NULL"),
        ("CAST(1 AS BINARY)", "00000001"),
        ("CAST(array('1', 'x') AS ARRAY<INT>)", "[1, ]"),
    ] {
        assert_eq!(evaluate(&ctx, expression).await, answer, "{expression}");
    }
}

/// The optimizer must not take the casts of one value to two types of timestamp for the same.
#[tokio::test]
async fn casts_to_both_types_of_timestamp() {
    let mut config = spark_session_config();
    let options = config.options_mut();
    options
        .set("datafusion.execution.time_zone", "Asia/Tokyo")
        .unwrap();
    let ctx = SessionContext::new_with_state(spark_session_state(config).unwrap());
    let expression = "concat(CAST(s AS TIMESTAMP), ' ', CAST(s AS TIMESTAMP_NTZ)) \
                      FROM VALUES ('2024-01-02 03:04:05Z') t(s)";
    let answer = "2024-01-02 12:04:05 2024-01-02 03:04:05";
    assert_eq!(evaluate(&ctx, expression).await, answer);
}

/// `explain` analyzes a plan that has been optimized, with filters in its scans.
#[tokio::test]
async fn casts_in_plans_that_were_optimized() {
    let ctx = SessionContext::new_with_state(spark_session_state(spark_session_config()).unwrap());
    let dir = std::env::temp_dir().join(format!("comet-casts-{}", std::process::id()));
    let path = dir.to_str().unwrap();
    let source = ctx.sql("SELECT 5 AS n").await.unwrap();
    let options = DataFrameWriteOptions::new();
    source.write_parquet(path, options, None).await.unwrap();
    ctx.register_parquet("t", path, ParquetReadOptions::default())
        .await
        .unwrap();
    let state = ctx.state();
    let sql = "SELECT n FROM t WHERE CAST(CAST(n AS DOUBLE) AS STRING) = '5.0'";
    let plan = plan_sql(&state, sql).await.unwrap();
    let plan = state.optimize(&plan).unwrap();
    let again = state.optimize(&plan);
    std::fs::remove_dir_all(&dir).unwrap();
    let again = again.unwrap().display_indent().to_string();
    assert!(again.contains("spark_cast"), "{again}");
}

/// A day keeps the local time when the clocks change, and 24 hours are 24 hours.
#[tokio::test]
async fn days_are_added_to_the_local_time() {
    let mut config = spark_session_config();
    let options = config.options_mut();
    options
        .set("datafusion.execution.time_zone", "America/Los_Angeles")
        .unwrap();
    let ctx = SessionContext::new_with_state(spark_session_state(config).unwrap());
    let noon = "TIMESTAMP'2024-03-09 12:00:00'";
    for (expression, answer) in [
        (
            format!("CAST({noon} + INTERVAL '1' DAY AS STRING)"),
            "2024-03-10 12:00:00",
        ),
        (
            format!("CAST(timestampadd(DAY, 1, {noon}) AS STRING)"),
            "2024-03-10 12:00:00",
        ),
        (
            format!("CAST(timestampadd(HOUR, 24, {noon}) AS STRING)"),
            "2024-03-10 13:00:00",
        ),
        (
            "CAST(TIMESTAMP'2024-11-04 12:00:00' - INTERVAL '2' DAY AS STRING)".into(),
            "2024-11-02 12:00:00",
        ),
    ] {
        assert_eq!(evaluate(&ctx, &expression).await, answer, "{expression}");
    }
}
