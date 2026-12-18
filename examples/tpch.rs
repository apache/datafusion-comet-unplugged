// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Times the TPC-H queries on a `comet-scheduler`. It takes the options of Ballista's `tpch
//! benchmark ballista` that Ballista's cluster benchmark (`benchmarks/cluster/run.py`) passes, and
//! writes the same JSON summary, so that harness can run these binaries in place of Ballista's.
//! The queries are read from `queries/q1.sql` to `queries/q22.sql` in the working directory.

use std::path::PathBuf;
use std::time::Instant;

use clap::Parser;
use comet_unplugged::dialect::parse_sql;
use datafusion::arrow::array::RecordBatch;
use datafusion::arrow::util::pretty::pretty_format_batches;
use datafusion::error::{DataFusionError, Result};
use datafusion::prelude::{ParquetReadOptions, SessionContext};
use datafusion::sql::parser::Statement;
use serde_json::{json, Value};

const TABLES: [&str; 8] = [
    "customer", "lineitem", "nation", "orders", "part", "partsupp", "region", "supplier",
];

/// How many rows of each query's answer to print, for comparing answers between engines.
const PRINTED_ROWS: usize = 200;

#[derive(Parser)]
struct Args {
    /// `benchmark ballista`, as Ballista's runner is called. Ignored.
    command: Vec<String>,
    #[arg(long)]
    host: String,
    #[arg(long, default_value_t = 50050)]
    port: u16,
    /// The directory with a directory of Parquet files for each table.
    #[arg(long)]
    path: String,
    #[arg(long, default_value = "parquet", value_parser = ["parquet"])]
    format: String,
    #[arg(long, default_value_t = 1)]
    iterations: usize,
    /// `datafusion.execution.target_partitions`.
    #[arg(long)]
    partitions: usize,
    /// Session settings, as KEY=VALUE.
    #[arg(short = 'c', long = "config")]
    config: Vec<String>,
    /// The query to run. All of them without it.
    #[arg(short, long)]
    query: Option<usize>,
    /// The directory to write the JSON summary to.
    #[arg(long)]
    output: PathBuf,
}

#[tokio::main]
async fn main() -> Result<()> {
    let args = Args::parse();
    let numbers = args.query.map_or((1..=22).collect(), |q| vec![q]);
    let mut queries = vec![];
    let mut failed = false;
    for query in numbers {
        let mut iterations = vec![];
        let mut record = json!({"query": query});
        if let Err(e) = run_query(&args, query, &mut iterations).await {
            println!("Query {query} failed: {e}");
            record["error"] = json!(e.to_string());
            failed = true;
        }
        record["iterations"] = json!(iterations);
        queries.push(record);
        // Written after every query, so that a run that dies keeps the finished ones.
        let summary = json!({"engine": "comet-unplugged", "queries": queries});
        std::fs::write(args.output.join("tpch-unplugged.json"), summary.to_string())?;
    }
    if failed {
        std::process::exit(1);
    }
    Ok(())
}

/// Runs one query in a session of its own, as Ballista's runner does. The time of an iteration
/// covers parsing, planning and collecting every statement of the query's file.
async fn run_query(args: &Args, query: usize, iterations: &mut Vec<Value>) -> Result<()> {
    let mut config = comet_unplugged::spark_session_config()
        .with_target_partitions(args.partitions)
        .with_collect_statistics(true);
    for setting in &args.config {
        let (key, value) = setting.split_once('=').ok_or_else(|| {
            DataFusionError::Configuration(format!("expected KEY=VALUE, got {setting}"))
        })?;
        config.options_mut().set(key, value)?;
    }
    let url = format!("df://{}:{}", args.host, args.port);
    let ctx = comet_unplugged::remote_with_config(&url, config).await?;
    for table in TABLES {
        let path = format!("{}/{table}/", args.path.trim_end_matches('/'));
        ctx.register_parquet(table, path, ParquetReadOptions::default())
            .await?;
    }
    let sql = tokio::fs::read_to_string(format!("queries/q{query}.sql")).await?;
    for i in 0..args.iterations {
        println!("{} query {query} iteration {i} started", unix_seconds());
        let start = Instant::now();
        let answer = run_script(&ctx, &sql).await?;
        let elapsed = start.elapsed().as_secs_f64();
        let row_count: usize = answer.iter().map(|b| b.num_rows()).sum();
        println!(
            "{} query {query} iteration {i} took {elapsed:.3} s and returned {row_count} rows",
            unix_seconds()
        );
        iterations.push(json!({"elapsed": elapsed, "row_count": row_count}));
        if i == 0 {
            print_answer(&answer)?;
        }
    }
    Ok(())
}

/// Runs every statement, and returns the rows of the query among them.
async fn run_script(ctx: &SessionContext, sql: &str) -> Result<Vec<RecordBatch>> {
    let mut answer = vec![];
    for statement in parse_sql(&ctx.state(), sql)? {
        let is_query = matches!(&statement, Statement::Statement(s)
            if matches!(s.as_ref(), datafusion::sql::sqlparser::ast::Statement::Query(_)));
        let plan = ctx.state().statement_to_plan(statement).await?;
        let batches = ctx.execute_logical_plan(plan).await?.collect().await?;
        if is_query {
            answer = batches;
        }
    }
    Ok(answer)
}

fn print_answer(batches: &[RecordBatch]) -> Result<()> {
    let mut left = PRINTED_ROWS;
    let mut head = vec![];
    for batch in batches {
        let n = left.min(batch.num_rows());
        head.push(batch.slice(0, n));
        left -= n;
    }
    println!("{}", pretty_format_batches(&head)?);
    Ok(())
}

fn unix_seconds() -> u64 {
    std::time::UNIX_EPOCH
        .elapsed()
        .map(|d| d.as_secs())
        .unwrap_or_default()
}
