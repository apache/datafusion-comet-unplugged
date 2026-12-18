// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! A Spark Connect server, so that PySpark and other Spark Connect clients can run queries on
//! `comet-scheduler`, or on DataFusion in this process.

use std::net::SocketAddr;

use ballista_core::config::LogRotationPolicy;
use clap::Parser;
use comet_unplugged::connect::{Backend, SparkConnectServer};
use comet_unplugged::logging;

#[cfg(not(target_env = "msvc"))]
#[global_allocator]
static GLOBAL: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

#[derive(Parser)]
#[command(version, about)]
struct Args {
    /// The address to serve Spark Connect on. 15002 is Spark's default port.
    #[arg(long, default_value = "0.0.0.0:15002")]
    bind: SocketAddr,

    /// The scheduler to run queries on, such as `df://localhost:50050`. Without it, queries run
    /// on DataFusion in this process, without Ballista.
    #[arg(long)]
    scheduler: Option<String>,

    /// Run the queries of new sessions in Ballista's pipelined execution mode (experimental),
    /// which streams batches between stages instead of writing shuffle files. The scheduler and
    /// its executors must run with the `push-staged` scheduling policy.
    #[arg(long, requires = "scheduler")]
    pipelined: bool,

    #[arg(long, default_value = "info")]
    log_level: String,
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args = Args::parse();
    logging::init(
        &args.log_level,
        None,
        "comet_connect",
        LogRotationPolicy::Never,
        false,
    );
    let backend = match args.scheduler {
        Some(url) => Backend::Ballista {
            url,
            pipelined: args.pipelined,
        },
        None => Backend::Local,
    };
    log::info!("Spark Connect on {} with {backend:?}", args.bind);
    tonic::transport::Server::builder()
        .add_service(SparkConnectServer::new(backend).into_service())
        .serve_with_shutdown(args.bind, async {
            let _ = tokio::signal::ctrl_c().await;
        })
        .await?;
    Ok(())
}
