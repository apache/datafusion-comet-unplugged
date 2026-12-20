// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Calls of Spark's functions, and the answers of Spark to them, from `tests/functions.txt`.

use std::sync::Arc;

use comet_unplugged::sql::plan_sql;
use comet_unplugged::{spark_session_config, spark_session_state, standalone};
use datafusion::arrow::array::Array;
use datafusion::arrow::util::display::array_value_to_string;
use datafusion::error::Result;
use datafusion::prelude::SessionContext;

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
        ("max(size(map_concat(map(a, 1), map(-a, 2))))", "2"),
        ("max(mask(concat('A', a)))", "Xn"),
        ("max_by(a, -a)", "1"),
        ("percentile(a, 0.75)", "2.5"),
        ("count_if(a > 1)", "2"),
        ("mode(a % 2)", "1"),
        ("round(skewness(a * a), 3)", "0.295"),
        ("last(a, true) - first(a)", "2"),
        ("sum(a)", "6"),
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
