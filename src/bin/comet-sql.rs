// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Runs Spark SQL statements on a `comet-scheduler`, or on a scheduler and executor in this
//! process, and prints their results.

use std::path::PathBuf;

use clap::Parser;
use comet_unplugged::dialect::parse_sql;
use datafusion::arrow::util::pretty::print_batches;
use datafusion::error::Result;
use datafusion::prelude::SessionContext;
use tokio::io::AsyncReadExt;

/// Statements come from `--command` and `--file` in that order, or from stdin without either.
#[derive(Parser)]
#[command(version, about)]
struct Args {
    /// The scheduler to run on, such as `df://localhost:50050`. Without it, a scheduler and an
    /// executor run in this process.
    #[arg(long)]
    scheduler: Option<String>,

    /// Run queries in Ballista's pipelined execution mode (experimental), which streams batches
    /// between stages instead of writing shuffle files. With `--scheduler`, the scheduler and its
    /// executors must run with the `push-staged` scheduling policy.
    #[arg(long)]
    pipelined: bool,

    /// SQL statements to run. Can be given more than once.
    #[arg(short = 'c', long = "command")]
    commands: Vec<String>,

    /// Files of SQL statements to run. Can be given more than once.
    #[arg(short = 'f', long = "file")]
    files: Vec<PathBuf>,
}

#[tokio::main]
async fn main() -> Result<()> {
    let args = Args::parse();
    let mut config = comet_unplugged::spark_session_config();
    if args.pipelined {
        config = comet_unplugged::pipelined(config)?;
    }
    let ctx = match &args.scheduler {
        Some(url) => comet_unplugged::remote_with_config(url, config).await?,
        None => comet_unplugged::standalone_with_config(config).await?,
    };

    let mut scripts = args.commands;
    for file in &args.files {
        scripts.push(tokio::fs::read_to_string(file).await?);
    }
    if scripts.is_empty() {
        let mut sql = String::new();
        tokio::io::stdin().read_to_string(&mut sql).await?;
        scripts.push(sql);
    }
    for sql in &scripts {
        run_script(&ctx, sql).await?;
    }
    Ok(())
}

async fn run_script(ctx: &SessionContext, sql: &str) -> Result<()> {
    let statements = parse_sql(&ctx.state(), sql)?;
    for statement in statements {
        // Each statement is planned against the session as the ones before it left it.
        let plan = ctx.state().statement_to_plan(statement).await?;
        let batches = ctx.execute_logical_plan(plan).await?.collect().await?;
        if !batches.is_empty() {
            print_batches(&batches)?;
        }
    }
    Ok(())
}
