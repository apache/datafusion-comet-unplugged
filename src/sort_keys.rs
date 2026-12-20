// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Sort keys as columns.
//!
//! Ballista 56 ends a stage below the merge of a global sort, and optimizes the rest of the plan
//! again when the stage is done. DataFusion then moves the sort above the finished stage, unless
//! each of its keys is a column. The sort becomes a new stage, and the same happens when that one is
//! done, so the query never ends. The rule of this module computes the keys below the sort.

use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::Transformed;
use datafusion::common::{Column, Result};
use datafusion::logical_expr::expr::Sort as SortExpr;
use datafusion::logical_expr::expr_rewriter::NamePreserver;
use datafusion::logical_expr::{Expr, LogicalPlan, LogicalPlanBuilder, Sort, Window};
use datafusion::optimizer::AnalyzerRule;

/// Computes the keys of global sorts, also those of window functions, in a projection below them.
#[derive(Debug, Default)]
pub struct SortKeys;

impl AnalyzerRule for SortKeys {
    fn name(&self) -> &str {
        "sort_keys"
    }

    fn analyze(&self, plan: LogicalPlan, _config: &ConfigOptions) -> Result<LogicalPlan> {
        let plan = plan.transform_up_with_subqueries(|plan| match plan {
            LogicalPlan::Sort(sort) => of_sort(sort),
            LogicalPlan::Window(window) => of_window(window),
            plan => Ok(Transformed::no(plan)),
        })?;
        Ok(plan.data)
    }
}

/// The keys that are computed, and the names of their columns.
#[derive(Default)]
struct Computed(Vec<Expr>);

impl Computed {
    fn name(i: usize) -> String {
        format!("__sort_key_{i}")
    }

    /// Replaces each key that is neither a column nor a constant with a column.
    fn replace(&mut self, keys: &mut [SortExpr]) {
        for key in keys {
            if matches!(key.expr, Expr::Column(_) | Expr::Literal(..)) {
                continue;
            }
            let i = self.0.iter().position(|e| *e == key.expr);
            let i = i.filter(|_| !key.expr.is_volatile()).unwrap_or_else(|| {
                self.0.push(key.expr.clone());
                self.0.len() - 1
            });
            key.expr = Expr::Column(Column::from_name(Self::name(i)));
        }
    }

    /// `input` with the computed keys after its columns.
    fn project(self, input: &LogicalPlan) -> Result<LogicalPlan> {
        let keys = self.0.into_iter().enumerate();
        let keys = keys.map(|(i, e)| e.alias(Self::name(i)));
        LogicalPlanBuilder::from(input.clone())
            .project(columns(input).into_iter().chain(keys))?
            .build()
    }
}

fn columns(plan: &LogicalPlan) -> Vec<Expr> {
    plan.schema()
        .columns()
        .into_iter()
        .map(Expr::Column)
        .collect()
}

fn of_sort(mut sort: Sort) -> Result<Transformed<LogicalPlan>> {
    let mut keys = Computed::default();
    keys.replace(&mut sort.expr);
    if keys.0.is_empty() {
        return Ok(Transformed::no(LogicalPlan::Sort(sort)));
    }
    let output = columns(&sort.input);
    sort.input = keys.project(&sort.input)?.into();
    let plan = LogicalPlanBuilder::from(LogicalPlan::Sort(sort));
    Ok(Transformed::yes(plan.project(output)?.build()?))
}

fn of_window(window: Window) -> Result<Transformed<LogicalPlan>> {
    let mut keys = Computed::default();
    let plan = LogicalPlan::Window(window.clone());
    let names = NamePreserver::new(&plan);
    let exprs = window.window_expr.iter().map(|expr| {
        let name = names.save(expr);
        let mut expr = expr.clone();
        let mut function = &mut expr;
        while let Expr::Alias(alias) = function {
            function = &mut alias.expr;
        }
        if let Expr::WindowFunction(function) = function {
            // The rows of a partition come from a shuffle, which does not keep any order.
            if function.params.partition_by.is_empty() {
                keys.replace(&mut function.params.order_by);
            }
        }
        name.restore(expr)
    });
    let exprs = exprs.collect::<Vec<_>>();
    if keys.0.is_empty() {
        return Ok(Transformed::no(plan));
    }
    let input = keys.project(&window.input)?;
    let window = Window::try_new(exprs, input.into())?;
    let windows = LogicalPlanBuilder::from(LogicalPlan::Window(window));
    Ok(Transformed::yes(windows.project(columns(&plan))?.build()?))
}
