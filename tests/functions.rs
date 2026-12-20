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

/// An argument, a call with `{}` in its place, and the answer.
type CallOverColumn = (String, String, String);

/// The calls in `functions.txt`, with one of their arguments replaced with a column.
fn calls_over_columns() -> Vec<CallOverColumn> {
    let mut calls = vec![];
    for line in include_str!("functions.txt").lines() {
        let Some((expression, answer)) = line.split_once(" => ") else {
            continue;
        };
        let Some((name, rest)) = expression.split_once('(') else {
            continue;
        };
        let is_name = |c: char| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_';
        if line.starts_with('#') || expression.contains(" FROM ") || !name.chars().all(is_name) {
            continue;
        }
        // The start and end of each argument in `rest`.
        let (mut arguments, mut start, mut depth, mut quote) = (vec![], 0, 0, None);
        let mut characters = rest.char_indices();
        while let Some((at, c)) = characters.next() {
            match c {
                '\\' if quote.is_some() => {
                    characters.next();
                }
                c if quote == Some(c) => quote = None,
                _ if quote.is_some() => {}
                '\'' | '"' | '`' => quote = Some(c),
                '(' | '[' => depth += 1,
                ')' | ']' if depth > 0 => depth -= 1,
                ')' => {
                    arguments.push(start..at);
                    break;
                }
                ',' if depth == 0 => {
                    arguments.push(start..at);
                    start = at + 1;
                }
                _ => {}
            }
        }
        for argument in arguments.into_iter().take(2) {
            let value = rest[argument.clone()].trim();
            if !value.is_empty() && !value.contains("->") && !rest.contains('{') {
                let (before, after) = (&rest[..argument.start], &rest[argument.end..]);
                let call = format!("{name}({before} {{}}{after}");
                calls.push((value.to_string(), call, answer.to_string()));
            }
        }
    }
    calls
}

/// The scheduler analyzes and optimizes a plan again, and an executor has its functions by name, so
/// both can take what an optimizer rule made of a function for another one. Calls with constants
/// alone do not show that, as they are evaluated before.
#[tokio::test]
async fn executors_run_functions_over_columns() {
    let local = spark_session_state(spark_session_config()).unwrap();
    let local = SessionContext::new_with_state(local);
    let mut calls = vec![];
    for (value, call, answer) in calls_over_columns() {
        let query = format!("{} FROM VALUES ({value}) t(c)", call.replace("{}", "c"));
        // Some arguments must be constant.
        if answer != "ERROR" && evaluate(&local, &query).await == answer {
            calls.push((value, call, answer));
        }
    }
    assert!(calls.len() > 800, "{} calls", calls.len());
    let ctx = standalone().await.unwrap();
    let mut wrong = vec![];
    for calls in calls.chunks(40) {
        let list = |f: &dyn Fn(usize, &CallOverColumn) -> String| {
            let items = calls.iter().enumerate().map(|(i, call)| f(i, call));
            items.collect::<Vec<_>>().join(", ")
        };
        let query = format!(
            "SELECT {} FROM VALUES ({}) t({})",
            list(&|i, (_, call, _)| format!("{} AS r{i}", call.replace("{}", &format!("c{i}")))),
            list(&|_, (value, _, _)| value.clone()),
            list(&|i, _| format!("c{i}")),
        );
        let run = async {
            let plan = plan_sql(&ctx.state(), &query).await?;
            ctx.execute_logical_plan(plan).await?.collect().await
        };
        let batches = run.await;
        for (i, (value, call, answer)) in calls.iter().enumerate() {
            let ours = match &batches {
                Ok(batches) if batches[0].column(i).logical_null_count() > 0 => "NULL".to_string(),
                Ok(batches) => array_value_to_string(batches[0].column(i), 0).unwrap(),
                // One of the calls fails. This finds out which.
                Err(_) => {
                    let call = call.replace("{}", "c");
                    evaluate(&ctx, &format!("{call} FROM VALUES ({value}) t(c)")).await
                }
            };
            if ours != *answer {
                let call = call.replace("{}", value);
                wrong.push(format!("{call} => {ours}, and not {answer}"));
            }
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
