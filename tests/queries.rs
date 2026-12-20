// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Queries, and the answers of Spark to them, from `tests/generators.txt`,
//! `tests/pivot.txt` and `tests/sorting.txt`.

use comet_unplugged::sql::plan_sql;
use comet_unplugged::{spark_session_config, spark_session_state, standalone};
use datafusion::arrow::util::display::array_value_to_string;
use datafusion::error::Result;
use datafusion::prelude::SessionContext;

const GENERATORS: &str = include_str!("generators.txt");
const PIVOT: &str = include_str!("pivot.txt");
const SORTING: &str = include_str!("sorting.txt");

/// The rows of `query`, sorted unless `ordered`, or `ERROR`. If `names`, after the names of its
/// columns.
async fn rows(ctx: &SessionContext, query: &str, names: bool, ordered: bool) -> String {
    let run = async {
        let plan = plan_sql(&ctx.state(), query).await?;
        let header = plan
            .schema()
            .fields()
            .iter()
            .map(|f| f.name().as_str())
            .collect::<Vec<_>>()
            .join(", ");
        let batches = ctx.execute_logical_plan(plan).await?.collect().await?;
        let mut rows = vec![];
        for batch in &batches {
            for row in 0..batch.num_rows() {
                let values: Result<Vec<_>> = batch
                    .columns()
                    .iter()
                    .map(
                        |c| match c.logical_nulls().is_some_and(|n| n.is_null(row)) {
                            true => Ok("NULL".to_string()),
                            false => Ok(array_value_to_string(c, row)?),
                        },
                    )
                    .collect();
                rows.push(values?.join(", "));
            }
        }
        if !ordered {
            rows.sort();
        }
        let rows = rows.join("; ");
        Ok(if names {
            format!("{header}: {rows}")
        } else {
            rows
        })
    };
    let result: Result<String> = run.await;
    result.unwrap_or_else(|_| "ERROR".to_string())
}

/// A line without an answer is a `WITH` clause, which goes before each of the queries after it.
async fn check(ctx: &SessionContext, file: &str, names: bool, ordered: bool) {
    let mut wrong = vec![];
    let mut with = "";
    for line in file.lines() {
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let Some((query, answer)) = line.rsplit_once(" => ") else {
            with = line;
            continue;
        };
        let ours = rows(ctx, &format!("{with} {query}"), names, ordered).await;
        if ours != answer {
            wrong.push(format!("{query} => {ours}, and not {answer}"));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

#[tokio::test]
async fn queries_return_what_spark_returns() {
    let state = spark_session_state(spark_session_config()).unwrap();
    let ctx = SessionContext::new_with_state(state);
    check(&ctx, GENERATORS, false, false).await;
    check(&ctx, PIVOT, true, false).await;
    check(&ctx, SORTING, true, true).await;
}

#[tokio::test]
async fn executors_run_queries() {
    let ctx = standalone().await.unwrap();
    check(&ctx, GENERATORS, false, false).await;
    check(&ctx, PIVOT, true, false).await;
    check(&ctx, SORTING, true, true).await;
}
