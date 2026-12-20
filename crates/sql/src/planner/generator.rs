// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Generators such as `explode`, which make several rows of one. A
//! [`PlannerExtension`](super::PlannerExtension) plans the functions, and this
//! module the places where a query can have them: the select list, `LATERAL
//! VIEW` and `LATERAL` table functions.

use std::sync::Arc;

use datafusion_common::{DFSchema, Result, TableReference, not_impl_err, plan_err};
use datafusion_expr::planner::ContextProvider;
use datafusion_expr::utils::{find_aggregate_exprs, find_window_exprs};
use datafusion_expr::{Expr, LogicalPlan, LogicalPlanBuilder};

use super::query::Organization;
use super::utils::column_expr;
use super::{Generated, PlannerContext, SparkSqlPlanner, normalize_name};
use crate::ast::{self, FunctionArg, Ident, Select, SelectItem, TableAlias};

/// The generator of a select list.
#[derive(Clone, Copy)]
pub(crate) struct GeneratorItem<'q> {
    /// Its position in the list.
    index: usize,
    function: &'q ast::Function,
    /// The names that its columns are given, if any.
    aliases: &'q [Ident],
}

impl<S: ContextProvider> SparkSqlPlanner<'_, S> {
    pub(crate) fn is_generator(&self, name: &ast::ObjectName) -> bool {
        let name = name.to_string().to_lowercase();
        self.extensions.iter().any(|e| e.is_generator(&name))
    }

    /// The one generator that a select list can have.
    pub(crate) fn generator_item<'q>(
        &self,
        items: &'q [SelectItem],
    ) -> Result<Option<GeneratorItem<'q>>> {
        let mut found = None;
        for (index, item) in items.iter().enumerate() {
            let (expr, aliases) = match item {
                SelectItem::Expr { expr, alias } => (expr, alias.as_slice()),
                SelectItem::MultiAlias { expr, aliases } => (expr, aliases.as_slice()),
                SelectItem::Wildcard(_) => continue,
            };
            match expr {
                ast::Expr::Function(function) if self.is_generator(&function.name) => {
                    if found.is_some() {
                        return plan_err!(
                            "[UNSUPPORTED_GENERATOR.MULTI_GENERATOR] Only one generator is allowed per SELECT clause"
                        );
                    }
                    found = Some(GeneratorItem {
                        index,
                        function,
                        aliases,
                    });
                }
                _ if matches!(item, SelectItem::MultiAlias { .. }) => {
                    return plan_err!(
                        "{expr} is not a generator, so it cannot have several aliases"
                    );
                }
                _ => {}
            }
        }
        Ok(found)
    }

    /// Plans the rows that a generator makes of each row of `input`. The plan has
    /// the columns of `input`, and others that the generator's columns, which
    /// have names, are made of.
    fn generate(
        &self,
        name: &ast::ObjectName,
        args: Vec<Expr>,
        outer: bool,
        aliases: &[Ident],
        input: LogicalPlan,
    ) -> Result<Generated> {
        let name = name.to_string().to_lowercase();
        let Some(extension) = self.extensions.iter().find(|e| e.is_generator(&name))
        else {
            return plan_err!("{name} is not a generator");
        };
        let mut generated =
            extension.plan_generator(&name, args, outer, input, self.context)?;
        if !aliases.is_empty() {
            let count = generated.columns.len();
            if aliases.len() != count {
                return plan_err!(
                    "[UDTF_ALIAS_NUMBER_MISMATCH] {name} returns {count} columns, but there are {} aliases",
                    aliases.len()
                );
            }
            for ((name, _), alias) in generated.columns.iter_mut().zip(aliases) {
                *name = alias.value.clone();
            }
        }
        Ok(generated)
    }

    fn generator_args(
        &self,
        args: &[FunctionArg],
        schema: &DFSchema,
        ctx: &mut PlannerContext,
    ) -> Result<Vec<Expr>> {
        args.iter()
            .map(|arg| match arg {
                FunctionArg::Unnamed(arg) => self.plan_expr(arg, schema, ctx),
                // The name of the one argument of those that have one.
                FunctionArg::Named { name, value }
                    if args.len() == 1
                        && ["collection", "input"]
                            .iter()
                            .any(|n| name.value.eq_ignore_ascii_case(n)) =>
                {
                    self.plan_expr(value, schema, ctx)
                }
                _ => plan_err!("A generator has no such argument"),
            })
            .collect()
    }

    /// Plans the rows of a generator beside those of `input`, for `LATERAL VIEW`
    /// and `LATERAL` table functions. `None` if the function is not a generator.
    pub(crate) fn plan_lateral_generator(
        &self,
        input: LogicalPlan,
        (name, args): (&ast::ObjectName, &[FunctionArg]),
        outer: bool,
        alias: &TableAlias,
        ctx: &mut PlannerContext,
    ) -> Result<Option<LogicalPlan>> {
        if !self.is_generator(name) {
            return Ok(None);
        }
        let schema = Arc::clone(input.schema());
        let args = self.generator_args(args, &schema, ctx)?;
        let generated = self.generate(name, args, outer, &alias.columns, input)?;
        let qualifier = alias
            .name
            .as_ref()
            .map(|t| TableReference::bare(normalize_name(t)));
        let mut projection: Vec<Expr> =
            schema.iter().map(|(q, f)| column_expr(q, f)).collect();
        for (name, column) in generated.columns {
            projection.push(column.alias_qualified(qualifier.clone(), name));
        }
        LogicalPlanBuilder::from(generated.plan)
            .project(projection)?
            .build()
            .map(Some)
    }

    /// Plans a select list with a generator against `input`. Returns the plan
    /// with the generated rows, and the expressions of the list over it, whose
    /// window functions are of the generated rows. `None` if the query
    /// aggregates, which comes first.
    pub(crate) fn plan_generator_items(
        &self,
        items: &[SelectItem],
        item: GeneratorItem<'_>,
        input: &LogicalPlan,
        ctx: &mut PlannerContext,
    ) -> Result<Option<(LogicalPlan, Vec<Expr>)>> {
        let schema = input.schema();
        let args = self.generator_args(&item.function.args, schema, ctx)?;
        let mut exprs = self.plan_select_items(&items[..item.index], input, ctx)?;
        let after = self.plan_select_items(&items[item.index + 1..], input, ctx)?;
        if !find_window_exprs(&args).is_empty() {
            return plan_err!(
                "The arguments of a generator cannot have window functions"
            );
        }
        let all = args.iter().chain(&exprs).chain(&after);
        if !find_aggregate_exprs(all).is_empty() {
            return Ok(None);
        }
        let name = &item.function.name;
        let generated = self.generate(name, args, false, item.aliases, input.clone())?;
        exprs.extend(aliased(generated.columns));
        exprs.extend(after);
        Ok(Some((generated.plan, exprs)))
    }

    /// Plans a query that aggregates and then generates rows: a query of the
    /// arguments of the generator and the other items, then the generator.
    pub(crate) fn plan_generator_of_query(
        &self,
        select: &Select,
        item: GeneratorItem<'_>,
        input: &LogicalPlan,
        organization: &Organization<'_>,
        outer: &mut PlannerContext,
        ctx: &mut PlannerContext,
    ) -> Result<LogicalPlan> {
        if !organization.distribute_by.is_empty() {
            return not_impl_err!(
                "DISTRIBUTE BY of a query with a generator and aggregates is not supported"
            );
        }
        let mut items = select.projection.clone();
        items.remove(item.index);
        let planned = self.plan_select_items(&items, input, ctx)?;
        if !find_window_exprs(&planned).is_empty() {
            return not_impl_err!(
                "A query with a generator, aggregates and window functions is not supported"
            );
        }
        let before = self
            .plan_select_items(&items[..item.index], input, ctx)?
            .len();
        // The arguments come last, so that they are at known positions. Literals
        // stay where they are, since `stack` needs its first one.
        let mut args = item.function.args.clone();
        let mut moved = 0;
        for arg in &mut args {
            if let FunctionArg::Unnamed(expr) | FunctionArg::Named { value: expr, .. } =
                arg
                && !matches!(expr, ast::Expr::Literal(_))
            {
                let name = Ident::quoted(format!("__generator_argument_{moved}"));
                let column = ast::Expr::Identifier(name.clone());
                items.push(SelectItem::Expr {
                    expr: std::mem::replace(expr, column),
                    alias: Some(name),
                });
                moved += 1;
            }
        }
        let query = Select {
            projection: items,
            distinct: false,
            ..select.clone()
        };
        let windows = Organization {
            windows: organization.windows,
            ..Organization::none()
        };
        let plan = self.plan_select(&query, &windows, outer)?;
        let schema = Arc::clone(plan.schema());
        let mut exprs: Vec<Expr> =
            schema.iter().map(|(q, f)| column_expr(q, f)).collect();
        exprs.truncate(exprs.len() - moved);
        let args = self.generator_args(&args, &schema, ctx)?;
        let name = &item.function.name;
        let generated = self.generate(name, args, false, item.aliases, plan)?;
        exprs.splice(before..before, aliased(generated.columns));
        let mut builder = LogicalPlanBuilder::from(generated.plan).project(exprs)?;
        if select.distinct {
            builder = builder.distinct()?;
        }
        let plan = builder.build()?;
        let order_by = self.plan_output_order_by(&plan, organization.order_by, ctx)?;
        super::query::sort(plan, order_by)
    }
}

fn aliased(columns: Vec<(String, Expr)>) -> impl Iterator<Item = Expr> {
    columns.into_iter().map(|(name, column)| column.alias(name))
}
