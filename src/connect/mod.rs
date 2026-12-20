// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! A Spark Connect server: PySpark and the other Spark Connect clients run their queries on a
//! Spark SQL session of this crate.

mod catalog;
mod config;
mod ddl;
mod error;
mod lambda;
mod plan;
mod select;
mod service;
mod show;
mod stat;
mod subquery;
mod types;
mod write;

#[allow(clippy::all, missing_docs, rustdoc::all)]
pub mod proto {
    tonic::include_proto!("spark.connect");
}

pub(crate) use ddl::parse_schema;
pub use service::{Backend, SparkConnectServer};
pub(crate) use types::{arrow_type, catalog_string};
