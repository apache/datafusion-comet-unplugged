// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Queries with Spark's generators, and the answers of Spark to them, from `tests/generators.txt`.

use comet_unplugged::sql::plan_sql;
use comet_unplugged::{spark_session_config, spark_session_state, standalone};
use datafusion::arrow::util::display::array_value_to_string;
use datafusion::error::Result;
use datafusion::prelude::SessionContext;

/// The rows of `query`, sorted, or `ERROR`.
async fn rows(ctx: &SessionContext, query: &str) -> String {
    let run = async {
        let plan = plan_sql(&ctx.state(), query).await?;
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
        rows.sort();
        Ok(rows.join("; "))
    };
    let result: Result<String> = run.await;
    result.unwrap_or_else(|_| "ERROR".to_string())
}

async fn check(ctx: &SessionContext) {
    let mut wrong = vec![];
    for line in include_str!("generators.txt").lines() {
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let (query, answer) = line.rsplit_once(" => ").unwrap();
        let ours = rows(ctx, query).await;
        if ours != answer {
            wrong.push(format!("{query} => {ours}, and not {answer}"));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

#[tokio::test]
async fn generators_return_what_spark_returns() {
    let state = spark_session_state(spark_session_config()).unwrap();
    check(&SessionContext::new_with_state(state)).await;
}

#[tokio::test]
async fn executors_run_generators() {
    check(&standalone().await.unwrap()).await;
}
