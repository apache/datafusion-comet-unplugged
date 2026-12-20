// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! `PIVOT` and `UNPIVOT`. This module plans their expressions, and a
//! [`PlannerExtension`](super::PlannerExtension) the rest.

use std::sync::Arc;

use datafusion_common::{DFSchema, Result, not_impl_err};
use datafusion_expr::planner::ContextProvider;
use datafusion_expr::{Expr, LogicalPlan};

use super::query::column_name;
use super::using::visible_fields;
use super::utils::column_expr;
use super::{PlannerContext, SparkSqlPlanner};
use crate::ast::{self, Ident, ObjectName, Pivot, Unpivot};

/// The expressions of a `PIVOT`.
#[derive(Debug, Clone)]
pub struct PivotClause {
    pub group_by: Vec<Expr>,
    pub columns: Vec<Expr>,
    pub values: Vec<PivotValue>,
    /// The aggregates, and their names.
    pub aggregates: Vec<(Expr, String)>,
}

/// A value that gets columns of its own.
#[derive(Debug, Clone)]
pub struct PivotValue {
    /// The value for each of the pivot's columns.
    pub parts: Vec<Expr>,
    pub alias: Option<String>,
}

/// The expressions of an `UNPIVOT`.
#[derive(Debug, Clone)]
pub struct UnpivotClause {
    /// The columns that stay.
    pub ids: Vec<Expr>,
    /// What each row becomes: a name, and the value for each of `value_columns`.
    pub sources: Vec<(String, Vec<Expr>)>,
    pub name_column: String,
    pub value_columns: Vec<String>,
    /// Whether to keep the rows that have only NULLs in `value_columns`.
    pub include_nulls: bool,
}

impl<S: ContextProvider> SparkSqlPlanner<'_, S> {
    pub(crate) fn plan_pivot(
        &self,
        input: LogicalPlan,
        pivot: &Pivot,
        ctx: &mut PlannerContext,
    ) -> Result<LogicalPlan> {
        let schema = Arc::clone(input.schema());
        let columns = self.plan_names(&pivot.columns, &schema, ctx)?;
        let aggregates = pivot
            .aggregates
            .iter()
            .map(|(expr, alias)| {
                let name = alias_or(alias, || column_name(expr));
                Ok((self.plan_expr(expr, &schema, ctx)?, name))
            })
            .collect::<Result<Vec<_>>>()?;
        let values = pivot
            .values
            .iter()
            .map(|(value, alias)| {
                let parts = match value {
                    ast::Expr::Row(items) if columns.len() > 1 => items
                        .iter()
                        .map(|(part, _)| self.plan_expr(part, &schema, ctx))
                        .collect::<Result<Vec<_>>>()?,
                    _ => vec![self.plan_expr(value, &schema, ctx)?],
                };
                let alias = alias.as_ref().map(|a| a.value.clone());
                Ok(PivotValue { parts, alias })
            })
            .collect::<Result<Vec<_>>>()?;
        let used = columns.iter().chain(aggregates.iter().map(|(e, _)| e));
        let group_by = other_columns(&schema, used);
        let clause = PivotClause {
            group_by,
            columns,
            values,
            aggregates,
        };
        for extension in &self.extensions {
            let options = self.context.options();
            if let Some(plan) = extension.plan_pivot(&input, &clause, options)? {
                return self.apply_table_alias(plan, pivot.alias.as_ref());
            }
        }
        not_impl_err!("PIVOT is not supported")
    }

    pub(crate) fn plan_unpivot(
        &self,
        input: LogicalPlan,
        unpivot: &Unpivot,
        ctx: &mut PlannerContext,
    ) -> Result<LogicalPlan> {
        let schema = Arc::clone(input.schema());
        let sources = unpivot
            .columns
            .iter()
            .map(|(names, alias)| {
                let name = alias_or(alias, || {
                    let parts = names.iter().filter_map(|n| n.0.last());
                    let parts: Vec<&str> = parts.map(|p| p.value.as_str()).collect();
                    parts.join("_")
                });
                Ok((name, self.plan_names(names, &schema, ctx)?))
            })
            .collect::<Result<Vec<_>>>()?;
        let used = sources.iter().flat_map(|(_, values)| values);
        let ids = other_columns(&schema, used);
        let clause = UnpivotClause {
            ids,
            sources,
            name_column: unpivot.name_column.value.clone(),
            value_columns: unpivot
                .value_columns
                .iter()
                .map(|c| c.value.clone())
                .collect(),
            include_nulls: unpivot.include_nulls.unwrap_or(false),
        };
        for extension in &self.extensions {
            if let Some(plan) = extension.plan_unpivot(&input, &clause)? {
                return self.apply_table_alias(plan, unpivot.alias.as_ref());
            }
        }
        not_impl_err!("UNPIVOT is not supported")
    }

    fn plan_names(
        &self,
        names: &[ObjectName],
        schema: &DFSchema,
        ctx: &mut PlannerContext,
    ) -> Result<Vec<Expr>> {
        names
            .iter()
            .map(|name| {
                let name = match name.0.as_slice() {
                    [single] => ast::Expr::Identifier(single.clone()),
                    parts => ast::Expr::CompoundIdentifier(parts.to_vec()),
                };
                self.plan_expr(&name, schema, ctx)
            })
            .collect()
    }
}

fn alias_or(alias: &Option<Ident>, name: impl Fn() -> String) -> String {
    alias.as_ref().map_or_else(name, |a| a.value.clone())
}

/// The columns of `schema` that `used` does not have.
fn other_columns<'e>(
    schema: &DFSchema,
    used: impl Iterator<Item = &'e Expr>,
) -> Vec<Expr> {
    let used: Vec<Expr> = used
        .flat_map(|e| e.column_refs())
        .map(|c| Expr::Column(c.clone()))
        .collect();
    visible_fields(schema)
        .into_iter()
        .map(|(q, f)| column_expr(q, f))
        .filter(|column| !used.contains(column))
        .collect()
}
