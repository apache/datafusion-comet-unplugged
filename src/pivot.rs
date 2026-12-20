// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! `PIVOT` and `UNPIVOT`, of SQL and of DataFrames.

use std::sync::Arc;

use datafusion::arrow::datatypes::{DataType, Field};
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion::common::{plan_err, Column, DFSchema, Result};
use datafusion::functions::core::expr_ext::FieldAccessor;
use datafusion::functions::core::expr_fn::named_struct;
use datafusion::functions_aggregate::expr_fn::max;
use datafusion::functions_nested::expr_fn::make_array;
use datafusion::logical_expr::expr::{AggregateFunction, NullTreatment};
use datafusion::logical_expr::type_coercion::binary::type_union_resolution;
use datafusion::logical_expr::utils::find_aggregate_exprs;
use datafusion::logical_expr::{
    binary_expr, cast, lit, when, Expr, ExprSchemable, LogicalPlan, LogicalPlanBuilder, Operator,
};
use datafusion_spark_sql::planner::{PivotClause, PivotValue, UnpivotClause};

use crate::cast::text_of;
use crate::connect::catalog_string;

fn column(schema: &DFSchema, i: usize) -> Expr {
    Expr::Column(Column::from(schema.qualified_field(i)))
}

/// Plans a `PIVOT`: a row for each group, with a column for each value and aggregate.
pub fn pivot(
    input: LogicalPlan,
    pivot: PivotClause,
    options: &ConfigOptions,
) -> Result<LogicalPlan> {
    let PivotClause {
        group_by,
        columns,
        values,
        aggregates,
    } = pivot;
    let schema = Arc::clone(input.schema());
    for (aggregate, _) in &aggregates {
        check_columns_aggregated(aggregate)?;
    }
    let column_types = columns
        .iter()
        .map(|c| c.get_type(&schema))
        .collect::<Result<Vec<_>>>()?;
    let mut names = vec![];
    let mut constants = vec![];
    for PivotValue { parts, alias } in values {
        if parts.len() != columns.len() {
            return plan_err!(
                "[PIVOT_VALUE_DATA_TYPE_MISMATCH] A pivot value has {} parts, and the pivot has {} \
                 columns. SQLSTATE: 42K09",
                parts.len(),
                columns.len()
            );
        }
        if let Some(part) = parts.iter().find(|p| p.any_column_refs()) {
            return plan_err!(
                "[NON_LITERAL_PIVOT_VALUES] Literal expressions required for pivot values, found \
                 \"{part}\". SQLSTATE: 42K08"
            );
        }
        let value = match alias {
            Some(alias) => alias,
            None => value_name(&parts, options)?,
        };
        for (_, aggregate) in &aggregates {
            names.push(match aggregates.len() {
                1 => value.clone(),
                _ => format!("{value}_{aggregate}"),
            });
        }
        let parts = parts.into_iter().zip(&column_types);
        constants.push(parts.map(|(p, t)| cast(p, t.clone())).collect::<Vec<_>>());
    }
    let types = aggregates
        .iter()
        .map(|(e, _)| e.get_type(&schema))
        .collect::<Result<Vec<_>>>()?;
    let aggregates: Vec<Expr> = aggregates.into_iter().map(|(e, _)| e).collect();
    let groups = group_by.len();

    // Spark has two plans, which differ in what `count` gives for a value that a group does not
    // have: NULL in the first, and 0 in the second.
    let is_simple = |t: &DataType| t.is_numeric() || t == &DataType::Boolean;
    let (plan, outputs) = if types.iter().all(is_simple) {
        let mut keys = group_by;
        keys.extend(
            columns
                .into_iter()
                .enumerate()
                .map(|(i, c)| c.alias(format!("__pivot_column_{i}"))),
        );
        let width = keys.len();
        let (plan, results) = aggregate(input, keys, aggregates)?;
        let mut exprs: Vec<Expr> = (0..width).map(|i| column(plan.schema(), i)).collect();
        let results = results.into_iter().enumerate();
        exprs.extend(results.map(|(i, e)| e.alias(format!("__pivot_result_{i}"))));
        let plan = LogicalPlanBuilder::from(plan).project(exprs)?.build()?;
        let schema = Arc::clone(plan.schema());
        let mut picked = vec![];
        for value in constants {
            let keys = (groups..width).map(|i| column(&schema, i));
            let is_value = equal(keys, value);
            for i in width..schema.fields().len() {
                // One row of the group at most has the value.
                picked.push(max(when(is_value.clone(), column(&schema, i)).end()?));
            }
        }
        let groups = (0..groups).map(|i| column(&schema, i)).collect();
        aggregate(plan, groups, picked)?
    } else {
        let mut filtered = vec![];
        for value in constants {
            let is_value = equal(columns.iter().cloned(), value);
            for e in &aggregates {
                filtered.push(only_where(e.clone(), &is_value)?);
            }
        }
        aggregate(input, group_by, filtered)?
    };
    let mut exprs: Vec<Expr> = (0..groups).map(|i| column(plan.schema(), i)).collect();
    exprs.extend(outputs.into_iter().zip(names).map(|(e, n)| e.alias(n)));
    LogicalPlanBuilder::from(plan).project(exprs)?.build()
}

/// `column <=> value AND ...`
fn equal(columns: impl Iterator<Item = Expr>, values: Vec<Expr>) -> Expr {
    columns
        .zip(values)
        .map(|(c, v)| binary_expr(c, Operator::IsNotDistinctFrom, v))
        .reduce(Expr::and)
        .unwrap_or_else(|| lit(true))
}

/// The name that Spark gives the columns of a value: the value as a string.
fn value_name(parts: &[Expr], options: &ConfigOptions) -> Result<String> {
    let mut texts = vec![];
    for part in parts {
        texts.push(text_of(part.clone(), options)?.unwrap_or_else(|| "null".to_string()));
    }
    Ok(match texts.as_slice() {
        [text] => text.clone(),
        _ => format!("{{{}}}", texts.join(", ")),
    })
}

/// Fails if `e` has a column outside of an aggregate function.
fn check_columns_aggregated(e: &Expr) -> Result<()> {
    let mut outside = None;
    e.apply(|e| {
        Ok(match e {
            Expr::AggregateFunction(_) => TreeNodeRecursion::Jump,
            Expr::Column(c) => {
                outside = Some(c.clone());
                TreeNodeRecursion::Stop
            }
            _ => TreeNodeRecursion::Continue,
        })
    })?;
    match outside {
        Some(c) => plan_err!(
            "Aggregate expression required for pivot, but '{c}' did not appear in any aggregate \
             function."
        ),
        None => Ok(()),
    }
}

/// Aggregates `input` with the aggregate functions in `exprs`, and returns `exprs` over the result,
/// whose first columns are those of `group_by`.
fn aggregate(
    input: LogicalPlan,
    group_by: Vec<Expr>,
    exprs: Vec<Expr>,
) -> Result<(LogicalPlan, Vec<Expr>)> {
    let groups = group_by.len();
    let functions = find_aggregate_exprs(&exprs);
    // Names of their own, since one that is made of a filter can be very long.
    let named = functions
        .iter()
        .enumerate()
        .map(|(i, f)| f.clone().alias(format!("__pivot_aggregate_{i}")));
    let plan = LogicalPlanBuilder::from(input)
        .aggregate(group_by, named)?
        .build()?;
    let schema = plan.schema();
    let exprs = exprs.into_iter().map(|e| {
        let e = e.transform_down(|e| {
            Ok(match functions.iter().position(|f| *f == e) {
                Some(i) => {
                    Transformed::new(column(schema, groups + i), true, TreeNodeRecursion::Jump)
                }
                None => Transformed::no(e),
            })
        })?;
        Ok(e.data)
    });
    let exprs = exprs.collect::<Result<_>>()?;
    Ok((plan, exprs))
}

/// Makes the aggregate functions in `e` take only the rows where `condition` is true.
fn only_where(e: Expr, condition: &Expr) -> Result<Expr> {
    let e = e.transform_down(|e| {
        let Expr::AggregateFunction(mut f) = e else {
            return Ok(Transformed::no(e));
        };
        let AggregateFunction { func, params } = &mut f;
        params.filter = Some(Box::new(match params.filter.take() {
            Some(filter) => filter.and(condition.clone()),
            None => condition.clone(),
        }));
        // Spark gives the function NULLs in place of the other rows, and has these two skip them.
        if matches!(func.name(), "first_value" | "last_value") {
            params.null_treatment = Some(NullTreatment::IgnoreNulls);
        }
        Ok(Transformed::new(
            Expr::AggregateFunction(f),
            true,
            TreeNodeRecursion::Jump,
        ))
    })?;
    Ok(e.data)
}

/// Plans an `UNPIVOT`: a row for each of the sources of each row.
pub fn unpivot(input: LogicalPlan, unpivot: UnpivotClause) -> Result<LogicalPlan> {
    let UnpivotClause {
        ids,
        sources,
        name_column,
        value_columns,
        include_nulls,
    } = unpivot;
    if sources.is_empty() {
        return plan_err!(
            "[UNPIVOT_REQUIRES_VALUE_COLUMNS] At least one value column needs to be specified for \
             UNPIVOT, all columns specified as ids. SQLSTATE: 42K0A"
        );
    }
    let schema = Arc::clone(input.schema());
    let width = value_columns.len();
    if let Some((_, values)) = sources.iter().find(|(_, values)| values.len() != width) {
        return plan_err!(
            "[UNPIVOT_VALUE_SIZE_MISMATCH] All unpivot value columns must have the same size as \
             there are value column names ({width}), and one has {}. SQLSTATE: 428C4",
            values.len()
        );
    }
    let mut value_types = vec![];
    for i in 0..width {
        let types = sources
            .iter()
            .map(|(_, values)| values[i].get_type(&schema))
            .collect::<Result<Vec<_>>>()?;
        let Some(common) = common_type(&types) else {
            let listed = sources.iter().zip(&types);
            let listed: Vec<String> = listed
                .map(|((name, _), t)| {
                    format!("\"{}\" (`{name}`)", catalog_string(t).to_uppercase())
                })
                .collect();
            return plan_err!(
                "[UNPIVOT_VALUE_DATA_TYPE_MISMATCH] Unpivot value columns must share a least common \
                 type, some types do not: [{}]. SQLSTATE: 42K09",
                listed.join(", ")
            );
        };
        value_types.push(common);
    }
    // One array of structs for each row, unnested, gives the rows in Spark's order.
    let rows = sources.into_iter().map(|(name, values)| {
        let mut fields = vec![lit("name"), lit(name)];
        for (i, (value, t)) in values.into_iter().zip(&value_types).enumerate() {
            fields.extend([lit(format!("value{i}")), cast(value, t.clone())]);
        }
        named_struct(fields)
    });
    let rows = make_array(rows.collect());
    let n = ids.len();
    let mut exprs = ids;
    exprs.push(rows.alias("__unpivot"));
    let plan = LogicalPlanBuilder::from(input)
        .project(exprs)?
        .unnest_column("__unpivot")?
        .build()?;
    let schema = Arc::clone(plan.schema());
    let row = column(&schema, n);
    let mut exprs: Vec<Expr> = (0..n).map(|i| column(&schema, i)).collect();
    exprs.push(row.clone().field("name").alias(name_column));
    let values = (0..width).map(|i| row.clone().field(format!("value{i}")));
    let has_value = values.clone().map(Expr::is_not_null).reduce(Expr::or);
    exprs.extend(values.zip(value_columns).map(|(v, name)| v.alias(name)));
    let mut builder = LogicalPlanBuilder::from(plan);
    if let (false, Some(has_value)) = (include_nulls, has_value) {
        builder = builder.filter(has_value)?;
    }
    builder.project(exprs)?.build()
}

/// The type that values of `types` have in one column, where Spark has one without making strings
/// of them.
fn common_type(types: &[DataType]) -> Option<DataType> {
    let typed: Vec<&DataType> = types.iter().filter(|t| !t.is_null()).collect();
    let Some(first) = typed.first() else {
        return Some(DataType::Null);
    };
    if typed.iter().all(|t| t == first) {
        return Some((*first).clone());
    }
    if typed.iter().all(|t| t.is_numeric()) {
        // Spark computes a decimal and a float as doubles.
        if typed.iter().any(|t| t.is_decimal()) && typed.iter().any(|t| t.is_floating()) {
            return Some(DataType::Float64);
        }
        let typed: Vec<DataType> = typed.into_iter().cloned().collect();
        return type_union_resolution(&typed);
    }
    if typed
        .iter()
        .all(|t| matches!(t, DataType::Date32 | DataType::Timestamp(..)))
    {
        // `TIMESTAMP` before `TIMESTAMP_NTZ` before `DATE`.
        let zoned = |t: &&&DataType| matches!(t, DataType::Timestamp(_, Some(_)));
        let local = |t: &&&DataType| matches!(t, DataType::Timestamp(_, None));
        let widest = typed.iter().find(zoned).or(typed.iter().find(local));
        return widest.map(|t| (*t).clone());
    }
    let items: Option<Vec<DataType>> = typed
        .iter()
        .map(|t| match t {
            DataType::List(item) => Some(item.data_type().clone()),
            _ => None,
        })
        .collect();
    let item = common_type(&items?)?;
    Some(DataType::List(Arc::new(Field::new_list_field(item, true))))
}
