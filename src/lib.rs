// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Spark SQL on [Apache DataFusion Ballista], with the Spark functions of [datafusion-spark].
//!
//! The scheduler, every executor and every client need the same session setup: the client to
//! parse and plan Spark SQL, the scheduler to decode and plan the client's logical plans, and the
//! executors to decode the functions of the stages they run. [`spark_session_config`] and
//! [`spark_session_state`] are that setup.
//!
//! Spark semantics are best effort. The Comet Spark plugin is the choice when results must match
//! Spark.
//!
//! [Apache DataFusion Ballista]: https://datafusion.apache.org/ballista/
//! [datafusion-spark]: https://github.com/apache/datafusion-spark

pub mod aes;
pub mod aggregates;
pub mod cast;
pub mod collections;
pub mod connect;
pub mod create_function;
pub mod csv;
pub mod datetime;
pub mod expand;
pub mod functions;
pub mod generate;
pub mod interval;
mod jackson;
pub mod json;
pub mod lambda;
pub mod lazy;
pub mod logging;
pub mod number_format;
pub mod optimizer;
mod options;
pub mod pivot;
pub mod planner;
pub mod random;
pub mod regex;
pub mod row_ids;
pub mod sort_keys;
pub mod sql;
pub mod strings;
pub mod time;
pub mod time_of_day;
pub mod totals;
pub mod try_arithmetic;
pub mod udf;
pub mod zone;

use std::collections::HashMap;
use std::sync::Arc;

use ballista::prelude::SessionContextExt;
use ballista_core::config::{ExecutionMode, BALLISTA_EXECUTION_MODE};
use ballista_core::object_store::{session_config_with_s3_support, session_state_with_s3_support};
use ballista_core::registry::BallistaFunctionRegistry;
use create_function::{ExpandSqlUdafRule, SqlFunctionFactory};
use datafusion::common::config::Dialect;
use datafusion::common::parquet_config::DFTimeUnit;
use datafusion::error::Result;
use datafusion::execution::{FunctionRegistry, SessionState, SessionStateBuilder};
use datafusion::prelude::{SessionConfig, SessionContext};
use datafusion_spark::{SessionStateBuilderSpark, SparkOptions};

/// Ballista's session config with S3 support, plus the Spark SQL dialect, Spark's default catalog
/// and database names (`spark_catalog` and `default`), the `spark.*` options of datafusion-spark,
/// and Spark 4's defaults for null ordering and ANSI mode.
pub fn spark_session_config() -> SessionConfig {
    let mut config = session_config_with_s3_support()
        .with_option_extension(SparkOptions::default())
        .with_option_extension(json::JsonOptions::default());
    let options = config.options_mut();
    options.sql_parser.dialect = Dialect::Spark;
    options.catalog.default_catalog = "spark_catalog".to_string();
    options.catalog.default_schema = "default".to_string();
    options.sql_parser.default_null_ordering = "nulls_min".to_string();
    options.execution.enable_ansi_mode = true;
    // Spark writes a `timestamp` as an INT96 in UTC, unless told otherwise.
    options.execution.parquet.coerce_int96 = Some(DFTimeUnit::Microsecond);
    options.execution.parquet.coerce_int96_tz = Some("UTC".parse().expect("a time zone"));
    config
}

/// Ballista's session state with S3 support, with the Spark functions and expression planner of
/// datafusion-spark in place of DataFusion's functions of the same names, and Spark's generators
/// as table functions.
///
/// `config` must come from [`spark_session_config`], possibly with settings changed: a config
/// without the `spark.*` options would silently use their defaults.
pub fn spark_session_state(config: SessionConfig) -> Result<SessionState> {
    let state = session_state_with_s3_support(config)?;
    let mut rules = state.optimizers().to_vec();
    rules.insert(0, Arc::new(optimizer::IsolateVolatileFilters));
    rules.insert(0, Arc::new(optimizer::WrappingSums));
    let mut physical_rules = state.physical_optimizers().to_vec();
    physical_rules.insert(0, Arc::new(optimizer::StableLambdaVariables));
    let mut builder = SessionStateBuilder::new_from_existing(state)
        .with_spark_features()
        .with_optimizer_rules(rules)
        .with_physical_optimizer_rules(physical_rules);
    builder
        .expr_planners()
        .get_or_insert_with(Vec::new)
        .insert(0, Arc::new(planner::SparkOperatorPlanner));
    // `CREATE FUNCTION ... RETURN expr`. Calls of scalar SQL functions are replaced by their body
    // when expressions are simplified, and those of aggregate ones by `ExpandSqlUdafRule`.
    builder = builder.with_function_factory(Some(Arc::new(SqlFunctionFactory::default())));
    // Last, after the rule that coerces arguments. SQL aggregate functions are expanded first, so
    // that the rules after see their bodies.
    builder = builder.with_analyzer_rule(Arc::new(ExpandSqlUdafRule::default()));
    builder = builder.with_analyzer_rule(Arc::new(zone::SessionZone));
    builder = builder.with_analyzer_rule(Arc::new(cast::SparkCasts));
    builder = builder.with_analyzer_rule(Arc::new(lazy::LazyEvaluation));
    builder = builder.with_analyzer_rule(Arc::new(sort_keys::SortKeys));
    builder = builder.with_analyzer_rule(Arc::new(row_ids::RowIds));
    let mut state = builder.build();
    let extra = functions::spark_extra_functions();
    for f in extra
        .into_iter()
        .chain(datetime::datetime_functions())
        .chain(comet_unplugged_functions::scalar_functions())
        .chain([lambda::array_sort()])
        .chain(regex::regex_functions())
        .chain(strings::string_functions())
        .chain(collections::collection_functions())
        .chain(try_arithmetic::functions())
        .chain(time::time_functions())
        .chain(cast::cast_functions())
        .chain(interval::interval_functions())
        .chain(csv::csv_functions())
        .chain(json::json_functions())
        .chain(row_ids::functions())
        .chain(number_format::number_format_functions())
        .chain(aes::aes_functions())
        .chain(time_of_day::time_functions())
    {
        state.register_udf(f)?;
    }
    for f in aggregates::aggregate_functions()
        .into_iter()
        .chain(totals::total_functions())
    {
        state.register_udaf(f)?;
    }
    let lambda_functions = lambda::lambda_functions();
    for f in comet_unplugged_functions::higher_order_functions()
        .into_iter()
        .chain(lambda_functions)
    {
        state.register_higher_order_function(f)?;
    }
    let mut state = without_shadowed_functions(state);
    for (name, f) in generate::generator_table_functions() {
        state.register_udtf(&name, f);
    }
    Ok(state)
}

/// Spark's names for functions that are registered under other names: `mean` stays as Spark's
/// `avg`, and the rest are names Spark has that DataFusion spells differently.
const SCALAR_ALIASES: &[(&str, &str)] = &[
    ("starts_with", "startswith"),
    ("ends_with", "endswith"),
    ("lower", "lcase"),
    ("upper", "ucase"),
    ("signum", "sign"),
];
const AGGREGATE_ALIASES: &[(&str, &str)] = &[
    ("avg", "mean"),
    ("approx_distinct", "approx_count_distinct"),
    ("avg", "try_avg"),
    ("string_agg", "listagg"),
    ("bool_or", "any"),
    ("bool_or", "some"),
    ("bool_and", "every"),
    ("stddev", "std"),
    ("var_samp", "variance"),
    ("var", "variance"),
    ("first_value", "first"),
    ("first_value", "any_value"),
    ("last_value", "last"),
];
const WINDOW_ALIASES: &[(&str, &str)] = &[
    ("first_value", "first"),
    ("first_value", "any_value"),
    ("last_value", "last"),
];

/// The names that `table` adds to a function, besides those that it has.
fn aliases_of(
    table: &[(&'static str, &'static str)],
    name: &str,
    has: &[String],
) -> Vec<&'static str> {
    let added = table.iter().filter(|(n, _)| *n == name);
    let added = added.map(|(_, alias)| *alias);
    added.filter(|a| !has.iter().any(|h| h == a)).collect()
}

/// Drops each DataFusion function that a Spark function took a name or alias from, such as
/// DataFusion's `avg`, which kept only its alias `mean`, and `array_has`, which lost its alias
/// `array_contains`. Ballista rebuilds the session state on the client, the scheduler and every
/// executor, registering each function under all of its names in no fixed order. A function
/// left like this would take its names back in some of the rebuilt states, and the scheduler and
/// the executors could then plan and run the same query with different functions.
///
/// The names that go with them are not Spark's. It then adds Spark's names from the tables above.
fn without_shadowed_functions(state: SessionState) -> SessionState {
    fn owning<F>(
        functions: &HashMap<String, Arc<F>>,
        names: impl Fn(&F) -> Vec<String>,
    ) -> Vec<Arc<F>> {
        let mut kept: Vec<Arc<F>> = vec![];
        for f in functions.values() {
            let owns_all = names(f)
                .iter()
                .all(|n| functions.get(n).is_some_and(|g| Arc::ptr_eq(f, g)));
            if owns_all && !kept.iter().any(|k| Arc::ptr_eq(k, f)) {
                kept.push(Arc::clone(f));
            }
        }
        kept
    }
    let mut scalar = owning(state.scalar_functions(), |f| {
        [vec![f.name().to_string()], f.aliases().to_vec()].concat()
    });
    let mut aggregate = owning(state.aggregate_functions(), |f| {
        [vec![f.name().to_string()], f.aliases().to_vec()].concat()
    });
    // Spark's `any_value` is `first_value`, and DataFusion's ignores NULLs.
    aggregate.retain(|f| f.name() != "any_value");
    let mut window = owning(state.window_functions(), |f| {
        [vec![f.name().to_string()], f.aliases().to_vec()].concat()
    });
    for f in scalar.iter_mut() {
        let added = aliases_of(SCALAR_ALIASES, f.name(), f.aliases());
        if !added.is_empty() {
            *f = Arc::new(f.as_ref().clone().with_aliases(added));
        }
    }
    for f in aggregate.iter_mut() {
        let added = aliases_of(AGGREGATE_ALIASES, f.name(), f.aliases());
        if !added.is_empty() {
            *f = Arc::new(f.as_ref().clone().with_aliases(added));
        }
    }
    for f in window.iter_mut() {
        let added = aliases_of(WINDOW_ALIASES, f.name(), f.aliases());
        if !added.is_empty() {
            *f = Arc::new(f.as_ref().clone().with_aliases(added));
        }
    }
    SessionStateBuilder::new_from_existing(state)
        .with_scalar_functions(scalar)
        .with_aggregate_functions(aggregate)
        .with_window_functions(window)
        .build()
}

/// The functions an executor decodes stage plans with.
pub fn spark_function_registry() -> Result<BallistaFunctionRegistry> {
    Ok((&spark_session_state(spark_session_config())?).into())
}

/// A session that runs Spark SQL on the Ballista scheduler at `url`, such as
/// `df://localhost:50050`. The scheduler and executors must be `comet-scheduler` and
/// `comet-executor`, or set up with this crate's session config and state.
pub async fn remote(url: &str) -> Result<SessionContext> {
    remote_with_config(url, spark_session_config()).await
}

/// [`remote`], with `config` in place of [`spark_session_config`].
pub async fn remote_with_config(url: &str, config: SessionConfig) -> Result<SessionContext> {
    let state = spark_session_state(config)?;
    let ctx = SessionContext::remote_with_state(url, state).await?;
    with_spark_functions(ctx)
}

/// A session that runs Spark SQL on a scheduler and an executor in this process.
pub async fn standalone() -> Result<SessionContext> {
    standalone_with_config(spark_session_config()).await
}

/// [`standalone`], with `config` in place of [`spark_session_config`].
///
/// The scheduler in this process plans every job with `config`, so a setting changed with `SET`
/// after this returns does not reach it. Settings such as [`pipelined`] must be in `config`.
pub async fn standalone_with_config(config: SessionConfig) -> Result<SessionContext> {
    let state = spark_session_state(config)?;
    let ctx = SessionContext::standalone_with_state(state).await?;
    with_spark_functions(ctx)
}

/// `config` with Ballista's pipelined execution mode (experimental), which starts every task of
/// a job at once and streams batches between stages instead of writing shuffle files. A failed
/// task fails the job. A `comet-scheduler` and its executors run pipelined jobs only when started
/// with `--scheduler-policy push-staged` and `--task-scheduling-policy push-staged`;
/// [`standalone_with_config`] starts its own that way.
pub fn pipelined(mut config: SessionConfig) -> Result<SessionConfig> {
    config.options_mut().set(
        BALLISTA_EXECUTION_MODE,
        &ExecutionMode::Pipelined.to_string(),
    )?;
    Ok(config)
}

/// Ballista 56 replaces the functions of the state given to `remote_with_state` and
/// `standalone_with_state` with DataFusion's defaults on the client
/// (apache/datafusion-ballista#2959), so they are replaced with those of [`spark_session_state`]
/// again. Registering the Spark functions on top of DataFusion's would leave DataFusion functions
/// that share names with them, which [`without_shadowed_functions`] removes.
fn with_spark_functions(ctx: SessionContext) -> Result<SessionContext> {
    let spark = spark_session_state(spark_session_config())?;
    let state = SessionStateBuilder::new_from_existing(ctx.state())
        .with_scalar_functions(spark.scalar_functions().values().cloned().collect())
        .with_higher_order_functions(spark.higher_order_functions().values().cloned().collect())
        .with_aggregate_functions(spark.aggregate_functions().values().cloned().collect())
        .with_window_functions(spark.window_functions().values().cloned().collect())
        .with_table_functions(spark.table_functions().clone())
        .build();
    Ok(SessionContext::new_with_state(state))
}
