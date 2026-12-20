// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Optimizer rules that run before DataFusion's own.

use std::sync::Arc;

use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::common::Column;
use datafusion::error::Result;
use datafusion::logical_expr::expr_rewriter::NamePreserver;
use datafusion::logical_expr::{
    col, Expr, LogicalPlan, LogicalPlanBuilder, WindowFunctionDefinition,
};
use datafusion::optimizer::optimizer::ApplyOrder;
use datafusion::optimizer::{OptimizerConfig, OptimizerRule};
use datafusion::physical_expr::expressions::{LambdaExpr, LambdaVariable};
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::filter::{FilterExec, FilterExecBuilder};
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::ExecutionPlan;

use crate::totals::WRAPPING_SUM;

/// Computes a volatile filter predicate, such as `rand(1) < 0.5`, in a projection below the
/// filter, which then filters on that column. DataFusion's `PushDownFilter` pushes a predicate
/// that has no columns below an `Unnest`, where it runs once a row of the unnest's input instead
/// of once a row of its output (apache/datafusion#28433). It keeps a filter above a projection
/// whose expression is volatile.
#[derive(Debug, Default)]
pub struct IsolateVolatileFilters;

const PREDICATE: &str = "__volatile_predicate";

impl OptimizerRule for IsolateVolatileFilters {
    fn name(&self) -> &str {
        "isolate_volatile_filters"
    }

    fn apply_order(&self) -> Option<ApplyOrder> {
        Some(ApplyOrder::TopDown)
    }

    fn rewrite(
        &self,
        plan: LogicalPlan,
        _config: &dyn OptimizerConfig,
    ) -> Result<Transformed<LogicalPlan>> {
        let LogicalPlan::Filter(filter) = plan else {
            return Ok(Transformed::no(plan));
        };
        if !filter.predicate.is_volatile() {
            return Ok(Transformed::no(LogicalPlan::Filter(filter)));
        }
        let input = Arc::unwrap_or_clone(filter.input);
        let columns: Vec<Expr> = input
            .schema()
            .columns()
            .into_iter()
            .map(Expr::Column)
            .collect();
        let plan = LogicalPlanBuilder::from(input)
            .project(
                columns
                    .iter()
                    .cloned()
                    .chain([filter.predicate.alias(PREDICATE)]),
            )?
            .filter(col(Column::new_unqualified(PREDICATE)))?
            .project(columns)?
            .build()?;
        Ok(Transformed::yes(plan))
    }
}

/// Gives the variables of lambda functions indexes that stay right when DataFusion moves an
/// expression over another input, as it does to merge two projections or to evaluate one in a scan.
///
/// A variable's index is its position after the columns of the input, and DataFusion changes the
/// indexes of the columns without changing it (apache/datafusion#24372). Only the order of the
/// indexes matters, so indexes after those of any input do not have to change. This has to run
/// before the rules that move expressions. It does not cover the filters of joins.
#[derive(Debug, Default)]
pub struct StableLambdaVariables;

/// More columns than any input has.
const FIRST_VARIABLE: usize = 1 << 24;

type Scope = Vec<(String, usize)>;

fn with_stable_variables(
    expr: &Arc<dyn PhysicalExpr>,
    scope: &mut Scope,
) -> Result<Transformed<Arc<dyn PhysicalExpr>>> {
    if let Some(variable) = expr.downcast_ref::<LambdaVariable>() {
        // The innermost function with a parameter of this name has it.
        let found = scope.iter().rev().find(|(n, _)| n == variable.name());
        return Ok(match found {
            Some((_, index)) if *index != variable.index() => {
                let field = Arc::clone(variable.field());
                Transformed::yes(Arc::new(LambdaVariable::new(*index, field)))
            }
            _ => Transformed::no(Arc::clone(expr)),
        });
    }
    let outer = scope.len();
    if let Some(lambda) = expr.downcast_ref::<LambdaExpr>() {
        for name in lambda.params() {
            scope.push((name.clone(), FIRST_VARIABLE + scope.len()));
        }
    }
    let mut changed = false;
    let mut children = vec![];
    for child in expr.children() {
        let child = with_stable_variables(child, scope)?;
        changed |= child.transformed;
        children.push(child.data);
    }
    scope.truncate(outer);
    Ok(if changed {
        Transformed::yes(Arc::clone(expr).with_new_children(children)?)
    } else {
        Transformed::no(Arc::clone(expr))
    })
}

impl PhysicalOptimizerRule for StableLambdaVariables {
    fn name(&self) -> &str {
        "stable_lambda_variables"
    }

    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        _config: &ConfigOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let plan = plan.transform_up(|plan| {
            if let Some(projection) = plan.downcast_ref::<ProjectionExec>() {
                let mut changed = false;
                let mut exprs = vec![];
                for e in projection.expr() {
                    let expr = with_stable_variables(&e.expr, &mut vec![])?;
                    changed |= expr.transformed;
                    exprs.push((expr.data, e.alias.clone()));
                }
                if changed {
                    let input = Arc::clone(projection.input());
                    return Ok(Transformed::yes(Arc::new(ProjectionExec::try_new(
                        exprs, input,
                    )?)));
                }
            } else if let Some(filter) = plan.downcast_ref::<FilterExec>() {
                let predicate = with_stable_variables(filter.predicate(), &mut vec![])?;
                if predicate.transformed {
                    let filter = FilterExecBuilder::from(filter);
                    let filter = filter.with_predicate(predicate.data).build()?;
                    return Ok(Transformed::yes(Arc::new(filter)));
                }
            }
            Ok(Transformed::no(plan))
        })?;
        Ok(plan.data)
    }

    fn schema_check(&self) -> bool {
        true
    }
}

/// Without ANSI mode, a sum of integers wraps on overflow. Our `sum` fails instead, and cannot see
/// the mode.
#[derive(Debug, Default)]
pub struct WrappingSums;

impl OptimizerRule for WrappingSums {
    fn name(&self) -> &str {
        "wrapping_sums"
    }

    fn apply_order(&self) -> Option<ApplyOrder> {
        Some(ApplyOrder::TopDown)
    }

    fn rewrite(
        &self,
        plan: LogicalPlan,
        config: &dyn OptimizerConfig,
    ) -> Result<Transformed<LogicalPlan>> {
        let ansi = config.options().execution.enable_ansi_mode;
        if ansi || !matches!(plan, LogicalPlan::Aggregate(_) | LogicalPlan::Window(_)) {
            return Ok(Transformed::no(plan));
        }
        let wrapping = config
            .function_registry()
            .and_then(|r| r.udaf(WRAPPING_SUM).ok());
        let Some(wrapping) = wrapping else {
            return Ok(Transformed::no(plan));
        };
        let names = NamePreserver::new(&plan);
        plan.map_expressions(|expr| {
            let name = names.save(&expr);
            let expr = expr.transform(|e| {
                Ok(match e {
                    Expr::AggregateFunction(mut f) if f.func.name() == "sum" => {
                        f.func = Arc::clone(&wrapping);
                        Transformed::yes(Expr::AggregateFunction(f))
                    }
                    Expr::WindowFunction(mut f) if f.fun.name() == "sum" => {
                        f.fun = WindowFunctionDefinition::AggregateUDF(Arc::clone(&wrapping));
                        Transformed::yes(Expr::WindowFunction(f))
                    }
                    e => Transformed::no(e),
                })
            })?;
            Ok(expr.update_data(|e| name.restore(e)))
        })
    }
}
