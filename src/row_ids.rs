// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Spark's `monotonically_increasing_id()`.
//!
//! A function cannot count rows over batches, so the rule of this module numbers them with
//! `row_number() OVER ()` below the projection or filter that calls it. The ids are those Spark
//! gives when the rows are in one partition: 0, 1, 2 and so on. With more partitions, Spark puts
//! the index of the partition in the upper 31 bits.

use std::sync::Arc;

use datafusion::arrow::datatypes::DataType;
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::common::{exec_err, Column, Result};
use datafusion::functions_window::expr_fn::row_number;
use datafusion::logical_expr::expr_rewriter::NamePreserver;
use datafusion::logical_expr::{
    cast, lit, ColumnarValue, Expr, Filter, LogicalPlan, LogicalPlanBuilder, Projection,
    ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, Volatility, Window,
};
use datafusion::optimizer::AnalyzerRule;

const NAME: &str = "monotonically_increasing_id";
const ROW_NUMBER: &str = "__row_number";

/// The function, which the rule replaces before it runs.
pub fn functions() -> Vec<Arc<ScalarUDF>> {
    vec![Arc::new(ScalarUDF::new_from_impl(RowId {
        signature: Signature::nullary(Volatility::Volatile),
    }))]
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct RowId {
    signature: Signature,
}

impl ScalarUDFImpl for RowId {
    fn name(&self) -> &str {
        NAME
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _: &[DataType]) -> Result<DataType> {
        Ok(DataType::Int64)
    }

    fn invoke_with_args(&self, _: ScalarFunctionArgs) -> Result<ColumnarValue> {
        exec_err!("{NAME}() is supported only in projections and filters")
    }
}

/// Numbers the rows for the calls of `monotonically_increasing_id()`.
#[derive(Debug, Default)]
pub struct RowIds;

impl AnalyzerRule for RowIds {
    fn name(&self) -> &str {
        "row_ids"
    }

    fn analyze(&self, plan: LogicalPlan, _config: &ConfigOptions) -> Result<LogicalPlan> {
        let plan = plan.transform_up_with_subqueries(|plan| match plan {
            LogicalPlan::Projection(p) if p.expr.iter().any(calls) => of_projection(p),
            LogicalPlan::Filter(f) if calls(&f.predicate) => of_filter(f),
            plan => Ok(Transformed::no(plan)),
        })?;
        Ok(plan.data)
    }
}

fn calls(expr: &Expr) -> bool {
    let call = |e: &Expr| Ok(matches!(e, Expr::ScalarFunction(f) if f.name() == NAME));
    expr.exists(call).unwrap_or(false)
}

/// `input` with the number of each row, and the id of a row.
fn numbered(input: &LogicalPlan) -> Result<(LogicalPlan, Expr)> {
    let numbers = vec![row_number().alias(ROW_NUMBER)];
    let window = Window::try_new(numbers, Arc::new(input.clone()))?;
    let number = Expr::Column(Column::from_name(ROW_NUMBER));
    Ok((
        LogicalPlan::Window(window),
        cast(number, DataType::Int64) - lit(1i64),
    ))
}

fn with_ids(expr: Expr, id: &Expr) -> Result<Expr> {
    let replaced = expr.transform(|e| match &e {
        Expr::ScalarFunction(f) if f.name() == NAME => Ok(Transformed::yes(id.clone())),
        _ => Ok(Transformed::no(e)),
    });
    Ok(replaced?.data)
}

fn of_projection(projection: Projection) -> Result<Transformed<LogicalPlan>> {
    let (input, id) = numbered(&projection.input)?;
    let names = NamePreserver::new_for_projection();
    let exprs = projection.expr.into_iter().map(|expr| {
        let name = names.save(&expr);
        Ok(name.restore(with_ids(expr, &id)?))
    });
    let exprs = exprs.collect::<Result<Vec<_>>>()?;
    let projection = Projection::try_new(exprs, Arc::new(input))?;
    Ok(Transformed::yes(LogicalPlan::Projection(projection)))
}

fn of_filter(filter: Filter) -> Result<Transformed<LogicalPlan>> {
    let columns = filter
        .input
        .schema()
        .columns()
        .into_iter()
        .map(Expr::Column);
    let (input, id) = numbered(&filter.input)?;
    let filter = Filter::try_new(with_ids(filter.predicate, &id)?, Arc::new(input))?;
    let plan = LogicalPlanBuilder::from(LogicalPlan::Filter(filter)).project(columns)?;
    Ok(Transformed::yes(plan.build()?))
}
