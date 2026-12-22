// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! `CREATE FUNCTION ... RETURN expr` and `DROP FUNCTION` in Spark SQL.

use comet_unplugged::sql::plan_sql;
use comet_unplugged::{spark_session_config, spark_session_state};
use datafusion::arrow::util::pretty::pretty_format_batches;
use datafusion::error::Result;
use datafusion::prelude::SessionContext;

fn context() -> SessionContext {
    SessionContext::new_with_state(spark_session_state(spark_session_config()).unwrap())
}

async fn run(ctx: &SessionContext, sql: &str) -> Result<String> {
    let plan = plan_sql(&ctx.state(), sql).await?;
    let batches = ctx.execute_logical_plan(plan).await?.collect().await?;
    Ok(pretty_format_batches(&batches)?.to_string())
}

/// The rows of `sql`, one line each, with cells separated by `|`.
async fn rows(ctx: &SessionContext, sql: &str) -> Result<Vec<String>> {
    let table = run(ctx, sql).await?;
    Ok(table
        .lines()
        .skip(3)
        .filter(|l| !l.starts_with('+'))
        .map(|l| {
            let cells: Vec<&str> = l.trim_matches('|').split('|').map(str::trim).collect();
            cells.join("|")
        })
        .collect())
}

async fn error(ctx: &SessionContext, sql: &str) -> String {
    match run(ctx, sql).await {
        Ok(rows) => panic!("expected an error from {sql}, got\n{rows}"),
        Err(e) => e.to_string(),
    }
}

#[tokio::test]
async fn arguments_by_name() -> Result<()> {
    let ctx = context();
    run(
        &ctx,
        "CREATE TEMPORARY FUNCTION plus_one(x INT) RETURNS INT RETURN x + 1",
    )
    .await?;
    assert_eq!(rows(&ctx, "SELECT plus_one(1)").await?, ["2"]);
    // Names are not case sensitive, and an argument hides nothing outside the function.
    run(&ctx, "CREATE FUNCTION Sub(A BIGINT, b BIGINT) RETURN a - B").await?;
    assert_eq!(
        rows(
            &ctx,
            "SELECT SUB(a, 1) FROM VALUES (10), (20) AS t(a) ORDER BY 1"
        )
        .await?,
        ["9", "19"]
    );
    Ok(())
}

#[tokio::test]
async fn return_type_is_declared_or_that_of_the_body() -> Result<()> {
    let ctx = context();
    run(&ctx, "CREATE FUNCTION half(x DOUBLE) RETURN x / 2").await?;
    run(
        &ctx,
        "CREATE FUNCTION as_int(x DOUBLE) RETURNS INT RETURN x",
    )
    .await?;
    let table = run(&ctx, "SELECT half(3) AS h, as_int(2.7) AS i").await?;
    assert!(table.contains("| 1.5 | 2 |"), "{table}");
    let plan = plan_sql(&ctx.state(), "SELECT half(3) AS h, as_int(2.7) AS i").await?;
    let types: Vec<String> = plan
        .schema()
        .fields()
        .iter()
        .map(|f| f.data_type().to_string())
        .collect();
    assert_eq!(types, ["Float64", "Int32"]);
    Ok(())
}

#[tokio::test]
async fn defaults_and_functions_that_call_functions() -> Result<()> {
    let ctx = context();
    run(
        &ctx,
        "CREATE FUNCTION add_some(x BIGINT, y BIGINT DEFAULT 100) RETURN x + y",
    )
    .await?;
    run(
        &ctx,
        "CREATE FUNCTION twice(x BIGINT) RETURN add_some(x, x)",
    )
    .await?;
    run(&ctx, "CREATE FUNCTION ten() RETURN 10").await?;
    assert_eq!(
        rows(&ctx, "SELECT add_some(1), add_some(1, 2), twice(ten())").await?,
        ["101|3|20"]
    );
    Ok(())
}

#[tokio::test]
async fn in_where_group_by_and_order_by() -> Result<()> {
    let ctx = context();
    run(&ctx, "CREATE FUNCTION parity(x INT) RETURN x % 2").await?;
    let sql = "SELECT parity(a) AS p, count(*) FROM VALUES (1), (2), (3), (5) AS t(a) \
               WHERE parity(a) >= 0 GROUP BY parity(a) ORDER BY parity(a)";
    assert_eq!(rows(&ctx, sql).await?, ["0|1", "1|3"]);
    Ok(())
}

#[tokio::test]
async fn aggregate_functions() -> Result<()> {
    let ctx = context();
    run(
        &ctx,
        "CREATE FUNCTION my_avg(x DOUBLE) RETURN sum(x) / count(x)",
    )
    .await?;
    run(&ctx, "CREATE FUNCTION spread(x INT) RETURN max(x) - min(x)").await?;
    let sql =
        "SELECT g, my_avg(a), spread(a) FROM VALUES ('a', 1), ('a', 3), ('b', 10) AS t(g, a) \
               GROUP BY g HAVING my_avg(a) > 0 ORDER BY g";
    assert_eq!(rows(&ctx, sql).await?, ["a|2.0|2", "b|10.0|0"]);
    Ok(())
}

#[tokio::test]
async fn replace_and_drop() -> Result<()> {
    let ctx = context();
    run(&ctx, "CREATE FUNCTION f(x INT) RETURN x + 1").await?;
    assert!(error(&ctx, "CREATE FUNCTION f(x INT) RETURN x + 2")
        .await
        .contains("already exists"));
    run(&ctx, "CREATE FUNCTION IF NOT EXISTS f(x INT) RETURN x + 3").await?;
    assert_eq!(rows(&ctx, "SELECT f(1)").await?, ["2"]);
    run(&ctx, "CREATE OR REPLACE FUNCTION f(x INT) RETURN x + 2").await?;
    assert_eq!(rows(&ctx, "SELECT f(1)").await?, ["3"]);
    run(&ctx, "DROP TEMPORARY FUNCTION f").await?;
    assert!(error(&ctx, "SELECT f(1)").await.contains("f"));
    assert!(error(&ctx, "DROP FUNCTION f")
        .await
        .contains("does not exist"));
    run(&ctx, "DROP FUNCTION IF EXISTS f").await?;
    Ok(())
}

#[tokio::test]
async fn built_in_functions_stay() -> Result<()> {
    let ctx = context();
    let e = error(&ctx, "CREATE OR REPLACE FUNCTION abs(x INT) RETURN x").await;
    assert!(e.contains("built-in"), "{e}");
    let e = error(&ctx, "DROP FUNCTION abs").await;
    assert!(e.contains("built-in"), "{e}");
    assert_eq!(rows(&ctx, "SELECT abs(-1)").await?, ["1"]);
    Ok(())
}

#[tokio::test]
async fn unsupported_bodies() {
    let ctx = context();
    for (sql, message) in [
        ("CREATE FUNCTION f(x INT) RETURN y", "y"),
        (
            "CREATE FUNCTION f() RETURNS TABLE (a INT) RETURN SELECT 1",
            "returns a table",
        ),
        ("CREATE FUNCTION f() RETURN SELECT 1", "query as its body"),
        (
            "CREATE FUNCTION f() LANGUAGE PYTHON RETURN 1",
            "LANGUAGE SQL",
        ),
        (
            "CREATE FUNCTION f(x INT) RETURN (SELECT x)",
            "query as its body",
        ),
        ("CREATE FUNCTION f(x INT, x INT) RETURN x", "two arguments"),
    ] {
        let e = error(&ctx, sql).await;
        assert!(e.contains(message), "{sql}: {e}");
    }
}

#[tokio::test]
async fn other_create_and_drop_statements_still_parse() -> Result<()> {
    let ctx = context();
    run(&ctx, "CREATE TEMPORARY VIEW v AS SELECT 1 AS a").await?;
    assert_eq!(rows(&ctx, "SELECT a FROM v").await?, ["1"]);
    run(&ctx, "DROP VIEW v").await?;
    Ok(())
}
