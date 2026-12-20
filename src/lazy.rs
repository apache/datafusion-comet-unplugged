// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Expressions that Spark does not evaluate.
//!
//! Spark evaluates a row at a time, and stops when it knows the result. So `v != 0 AND 1 / v > 2` is
//! no error where `v` is 0, and neither is `element_at(m, 1 / v)` where `m` is NULL. DataFusion
//! evaluates the parts of an expression for all rows of a batch. The rule of this module puts those
//! that can fail into a `CASE`, which evaluates them only for the rows that need them.

use std::collections::HashSet;

use datafusion::arrow::datatypes::DataType;
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion::common::{DFSchema, Result, TableReference};
use datafusion::logical_expr::expr::InList;
use datafusion::logical_expr::expr_rewriter::NamePreserver;
use datafusion::logical_expr::utils::{conjunction, disjunction, merge_schema, split_binary_owned};
use datafusion::logical_expr::{
    when, BinaryExpr, Expr, ExprSchemable, Filter, LogicalPlan, Operator,
};
use datafusion::optimizer::AnalyzerRule;

/// The functions that stop at the first argument that is NULL, by the names that they have in
/// plans.
const FUNCTIONS: &[&str] = &[
    "array_append",
    "array_concat",
    "array_contains",
    "array_except",
    "array_has",
    "array_has_any",
    "array_insert",
    "array_intersect",
    "array_position",
    "array_prepend",
    "array_remove",
    "array_to_string",
    "array_union",
    "concat",
    "element_at",
    "get",
    "make_date",
    "map_contains_key",
    "map_from_arrays",
    "slice",
    "spark_array_item",
    "str_to_map",
    "try_element_at",
];

/// The functions that fail for some values in ANSI mode. Others may too, but a `CASE` keeps a
/// filter from being used to skip data, so this has the ones that queries guard against.
const FAILING: &[&str] = &[
    "make_date",
    "negative",
    "spark_add",
    "spark_array_item",
    "spark_cast",
    "spark_make_timestamp",
    "spark_multiply",
    "spark_subtract",
    "spark_to_timestamp",
];

/// The functions that fail for some values in any mode.
const FAILING_ALWAYS: &[&str] = &["element_at", "raise_error", "slice"];

/// The functions that fail if their second argument is 0.
const DIVISIONS: &[&str] = &["mod", "pmod", "spark_divide"];

/// How large an expression can be that is evaluated a second time, as a condition. This keeps
/// plans small when expressions are nested.
const MAX_SIZE: usize = 50;

/// Makes expressions that can fail conditional on those that Spark evaluates before them.
#[derive(Debug, Default)]
pub struct LazyEvaluation;

impl AnalyzerRule for LazyEvaluation {
    fn name(&self) -> &str {
        "lazy_evaluation"
    }

    fn analyze(&self, plan: LogicalPlan, config: &ConfigOptions) -> Result<LogicalPlan> {
        let ansi = config.execution.enable_ansi_mode;
        let plan = plan.transform_up_with_subqueries(|plan| {
            let mut schema = merge_schema(&plan.inputs());
            // Subqueries have columns of the query around them.
            schema.merge(plan.schema());
            let lazy = Lazy {
                schema: &schema,
                ansi,
            };
            match plan {
                LogicalPlan::Filter(Filter {
                    predicate, input, ..
                }) => {
                    let predicate = lazy.filter(predicate)?;
                    Ok(predicate.update_data(|p| LogicalPlan::Filter(Filter::new(p, input))))
                }
                // The conditions of joins stay as they are, to find the keys of hash joins.
                LogicalPlan::Join(_) => Ok(Transformed::no(plan)),
                plan => {
                    let names = NamePreserver::new(&plan);
                    let plan = plan.map_expressions(|expr| {
                        let name = names.save(&expr);
                        Ok(lazy.rewrite(expr)?.update_data(|e| name.restore(e)))
                    })?;
                    match plan.transformed {
                        true => plan.map_data(LogicalPlan::recompute_schema),
                        false => Ok(plan),
                    }
                }
            }
        })?;
        Ok(plan.data)
    }
}

struct Lazy<'a> {
    schema: &'a DFSchema,
    ansi: bool,
}

impl Lazy<'_> {
    /// The predicate of a filter. Its conditions on one table depend only on others on that table,
    /// as those are the ones that are pushed down to it. Those on more tables can be keys of joins.
    fn filter(&self, predicate: Expr) -> Result<Transformed<Expr>> {
        let conditions = split_binary_owned(predicate.clone(), Operator::And);
        if !conditions.iter().any(|c| self.can_fail(c)) {
            return Ok(Transformed::no(predicate));
        }
        let mut others = vec![];
        let mut tables: Vec<(Option<TableReference>, Vec<Expr>)> = vec![];
        for condition in conditions {
            let of: HashSet<_> = condition.column_refs().into_iter().collect();
            let of: HashSet<_> = of.into_iter().map(|c| c.relation.clone()).collect();
            let mut of = of.into_iter();
            match (of.next(), of.next(), has_subquery(&condition)) {
                (Some(table), None, false) => match tables.iter_mut().find(|t| t.0 == table) {
                    Some((_, conditions)) => conditions.push(condition),
                    None => tables.push((table, vec![condition])),
                },
                _ => others.push(condition),
            }
        }
        let mut all = vec![];
        for (_, conditions) in tables {
            let conditions = conditions.into_iter().map(|c| Ok(self.rewrite(c)?.data));
            all.push(self.chain(conditions.collect::<Result<_>>()?, Operator::And)?);
        }
        all.extend(others);
        Ok(match conjunction(all) {
            Some(all) => Transformed::yes(all),
            None => Transformed::no(predicate),
        })
    }

    fn rewrite(&self, e: Expr) -> Result<Transformed<Expr>> {
        match e {
            Expr::BinaryExpr(BinaryExpr { op, .. })
                if matches!(op, Operator::And | Operator::Or) =>
            {
                let mut changed = false;
                let mut parts = vec![];
                for part in split_binary_owned(e.clone(), op) {
                    let part = self.rewrite(part)?;
                    changed |= part.transformed;
                    parts.push(part.data);
                }
                if !changed && !parts.iter().skip(1).any(|p| self.can_fail(p)) {
                    return Ok(Transformed::no(e));
                }
                Ok(Transformed::yes(self.chain(parts, op)?))
            }
            e => e
                .map_children(|e| self.rewrite(e))?
                .transform_data(|e| match e {
                    Expr::InList(list) => self.in_list(list),
                    e => self.call(e),
                }),
        }
    }

    /// `parts` combined with `op`, AND or OR, where one that can fail is evaluated only if those
    /// before it do not decide the result.
    fn chain(&self, mut parts: Vec<Expr>, op: Operator) -> Result<Expr> {
        let combine = |parts: Vec<Expr>| match op {
            Operator::And => conjunction(parts),
            _ => disjunction(parts),
        };
        // What an earlier part evaluates for all rows does not have to wait in a later one.
        let mut evaluated = HashSet::new();
        let next = parts.iter().position(|part| {
            let failing = self.failing(part);
            let waits = !failing.is_subset(&evaluated);
            let first = evaluated.is_empty() && std::ptr::eq(part, &parts[0]);
            evaluated.extend(failing);
            waits && !first
        });
        let rest = next.map(|i| parts.split_off(i)).unwrap_or_default();
        let first = combine(parts).expect("there is at least one part");
        if rest.is_empty() {
            return Ok(first);
        }
        let mut rest = self.chain(rest, op)?;
        if is_repeatable(&first) {
            let undecided = match op {
                Operator::And => first.clone().is_not_false(),
                _ => first.clone().is_not_true(),
            };
            rest = when(undecided, rest).end()?;
        }
        Ok(combine(vec![first, rest]).expect("there are two parts"))
    }

    /// `value IN (..)`, which looks at the items in turn until it finds the value.
    fn in_list(&self, list: InList) -> Result<Transformed<Expr>> {
        let InList {
            expr: value,
            list: mut items,
            negated,
        } = list;
        let in_list = |items, negated| value.clone().in_list(items, negated);
        if !items.iter().any(|i| self.can_fail(i)) || !is_repeatable(&value) {
            return Ok(Transformed::no(in_list(items, negated)));
        }
        let mut parts = vec![];
        while let Some(i) = items.iter().rposition(|i| self.can_fail(i)) {
            parts.push(in_list(items.split_off(i), false));
        }
        if !items.is_empty() {
            parts.push(in_list(items, false));
        }
        parts.reverse();
        // A NULL is not compared with anything.
        let found = when(
            value.as_ref().clone().is_not_null(),
            self.chain(parts, Operator::Or)?,
        );
        let found = found.end()?;
        Ok(Transformed::yes(match negated {
            true => Expr::Not(Box::new(found)),
            false => found,
        }))
    }

    /// A call of a function that stops at a NULL.
    fn call(&self, e: Expr) -> Result<Transformed<Expr>> {
        let Expr::ScalarFunction(mut call) = e else {
            return Ok(Transformed::no(e));
        };
        let stops = FUNCTIONS.contains(&call.func.name());
        if !stops || !call.args.iter().skip(1).any(|a| self.can_fail(a)) {
            return Ok(Transformed::no(Expr::ScalarFunction(call)));
        }
        let mut changed = false;
        // What has to hold for Spark to come to the next argument.
        let mut conditions: Vec<Expr> = vec![];
        for arg in &mut call.args {
            if self.can_fail(arg) {
                if let Some(condition) = conjunction(std::mem::take(&mut conditions)) {
                    // It is NULL if one before it is, so the next one depends only on this.
                    *arg = when(condition, arg.clone()).end()?;
                    changed = true;
                }
            }
            if arg.nullable(self.schema).unwrap_or(true) {
                if !is_repeatable(arg) {
                    break;
                }
                conditions.push(arg.clone().is_not_null());
            }
        }
        let call = Expr::ScalarFunction(call);
        Ok(Transformed::new_transformed(call, changed))
    }

    fn can_fail(&self, e: &Expr) -> bool {
        e.exists(|e| Ok(self.fails(e))).unwrap_or(true)
    }

    /// The parts of `e` that can fail.
    fn failing(&self, e: &Expr) -> HashSet<Expr> {
        let mut failing = HashSet::new();
        let _ = e.apply(|e| {
            if self.fails(e) {
                failing.insert(e.clone());
            }
            Ok(TreeNodeRecursion::Continue)
        });
        failing
    }

    /// Whether `e` can be an error for some values of its arguments. An expression without columns
    /// is evaluated once when the query is planned.
    fn fails(&self, e: &Expr) -> bool {
        match e {
            Expr::ScalarFunction(call) => {
                let name = call.func.name();
                FAILING_ALWAYS.contains(&name) && has_column(e)
                    || self.ansi && FAILING.contains(&name) && has_column(e) && !self.is_text(e)
                    || self.ansi
                        && DIVISIONS.contains(&name)
                        && call.args.iter().skip(1).any(has_column)
            }
            Expr::BinaryExpr(BinaryExpr { op, right, .. }) if self.ansi => match op {
                Operator::Divide | Operator::Modulo | Operator::IntegerDivide => has_column(right),
                Operator::Plus | Operator::Minus | Operator::Multiply => {
                    let of = e.get_type(self.schema);
                    has_column(e) && of.map_or(true, |t| matches!(t, DataType::Decimal128(..)))
                }
                _ => false,
            },
            _ => false,
        }
    }

    /// Whether `e` is a cast to a string, which does not fail.
    fn is_text(&self, e: &Expr) -> bool {
        matches!(e, Expr::ScalarFunction(call) if call.func.name() == "spark_cast")
            && e.get_type(self.schema).is_ok_and(|t| t.is_string())
    }
}

fn has_column(e: &Expr) -> bool {
    let column = |e: &Expr| Ok(matches!(e, Expr::Column(_) | Expr::LambdaVariable(_)));
    e.exists(column).unwrap_or(true)
}

fn has_subquery(e: &Expr) -> bool {
    let subquery = |e: &Expr| {
        Ok(matches!(
            e,
            Expr::ScalarSubquery(_)
                | Expr::InSubquery(_)
                | Expr::Exists(_)
                | Expr::SetComparison(_)
                | Expr::OuterReferenceColumn(..)
        ))
    };
    e.exists(subquery).unwrap_or(true)
}

/// Whether `e` can be evaluated a second time for the same value.
fn is_repeatable(e: &Expr) -> bool {
    let mut size = 0;
    let _ = e.apply(|_| {
        size += 1;
        Ok(TreeNodeRecursion::Continue)
    });
    size <= MAX_SIZE && !e.is_volatile() && !has_subquery(e)
}
