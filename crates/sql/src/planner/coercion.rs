// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Spark's common type for a `DECIMAL` mixed with a `FLOAT` or `DOUBLE`, and for
//! a `DATE` mixed with a timestamp.
//!
//! Spark widens the first two to `DOUBLE`. DataFusion's coercion picks a `DECIMAL`
//! instead (`Decimal128(30, 15)` for a `DOUBLE`), which turns NaN, infinity
//! and large doubles into errors and rounds small ones, so that
//! `CAST(1e-20 AS DOUBLE) > 0.0` is false. Since Spark types `1.5` as a
//! `DECIMAL`, this comes up whenever a decimal literal meets a double. The
//! planner applies Spark's rule by casting the `DECIMAL` operands to
//! `DOUBLE` before DataFusion's coercion runs. See apache/datafusion#27185.
//!
//! Spark widens a `DATE` to the timestamp. DataFusion's coercion picks a
//! timestamp in nanoseconds without a time zone for both.

use std::sync::Arc;

use arrow::datatypes::DataType;
use datafusion_common::{DFSchema, Result};
use datafusion_expr::expr::Alias;
use datafusion_expr::{Expr, ExprSchemable, LogicalPlan, LogicalPlanBuilder, cast};

/// The type that Spark widens operands of `types` to, if DataFusion's coercion
/// picks another: `DOUBLE` for a `DECIMAL` with a `FLOAT` or `DOUBLE`, and the
/// type of the timestamp for one with a `DATE`.
fn wider_type<'a>(types: impl IntoIterator<Item = &'a DataType>) -> Option<DataType> {
    let types: Vec<_> = types.into_iter().map(value_type).collect();
    let given = || types.iter().filter(|t| ***t != DataType::Null);
    if given().all(|t| t.is_numeric()) {
        let mixed = given().any(|t| t.is_decimal()) && given().any(|t| t.is_floating());
        return mixed.then_some(DataType::Float64);
    }
    let is_timestamp = |t: &DataType| matches!(t, DataType::Timestamp(..));
    if !given().all(|t| is_timestamp(t) || **t == DataType::Date32) {
        return None;
    }
    // With a time zone, if one has it.
    let zoned = given().find(|t| matches!(t, DataType::Timestamp(_, Some(_))));
    let wider = zoned.or_else(|| given().find(|t| is_timestamp(t)))?;
    given().any(|t| t != wider).then(|| (*wider).clone())
}

/// Whether an operand of type `t` needs a cast to the `wider` type that
/// [`wider_type`] gave. A `FLOAT` is left for DataFusion's coercion.
fn is_narrower(t: &DataType, wider: &DataType) -> bool {
    let t = value_type(t);
    t.is_decimal() || (!t.is_numeric() && *t != DataType::Null && t != wider)
}

fn value_type(t: &DataType) -> &DataType {
    match t {
        DataType::Dictionary(_, value) => value_type(value),
        DataType::RunEndEncoded(_, values) => value_type(values.data_type()),
        t => t,
    }
}

/// Casts those of `exprs` that are not of the [`wider_type`] to it. Expressions
/// whose type cannot be computed yet are left for DataFusion's coercion.
pub fn widen_operands(exprs: Vec<Expr>, schema: &DFSchema) -> Vec<Expr> {
    let Ok(types) = exprs
        .iter()
        .map(|e| e.get_type(schema))
        .collect::<Result<Vec<_>>>()
    else {
        return exprs;
    };
    let Some(wider) = wider_type(&types) else {
        return widen_array_items(exprs, &types);
    };
    exprs
        .into_iter()
        .zip(&types)
        .map(|(expr, t)| {
            if is_narrower(t, &wider) {
                cast(expr, wider.clone())
            } else {
                expr
            }
        })
        .collect()
}

/// The same for the items of arrays, if `exprs` are all arrays.
fn widen_array_items(exprs: Vec<Expr>, types: &[DataType]) -> Vec<Expr> {
    let mut items = vec![];
    for t in types {
        match t {
            DataType::List(item) => items.push(item.data_type()),
            DataType::Null => {}
            _ => return exprs,
        }
    }
    let Some(wider) = wider_type(items) else {
        return exprs;
    };
    exprs
        .into_iter()
        .zip(types)
        .map(|(expr, t)| match t {
            DataType::List(item) if is_narrower(item.data_type(), &wider) => {
                let item = item.as_ref().clone().with_data_type(wider.clone());
                cast(expr, DataType::List(Arc::new(item)))
            }
            _ => expr,
        })
        .collect()
}

/// Applies [`widen_operands`] to `exprs[from..]`, leaving the leading
/// arguments, such as the condition of `if`, as they are.
pub fn widen_operands_from(
    mut exprs: Vec<Expr>,
    from: usize,
    schema: &DFSchema,
) -> Vec<Expr> {
    if exprs.len() <= from + 1 {
        return exprs;
    }
    let tail = exprs.split_off(from);
    exprs.extend(widen_operands(tail, schema));
    exprs
}

/// The argument position from which a function's arguments share Spark's
/// common type, for the functions that widen their arguments to one type.
pub fn common_type_arguments(function: &str) -> Option<usize> {
    match function {
        "coalesce" | "nvl" | "ifnull" | "nullif" | "greatest" | "least" | "array" => {
            Some(0)
        }
        // The first argument is a condition or the value being tested.
        "if" | "nvl2" => Some(1),
        _ => None,
    }
}

/// Widens each column of `VALUES` rows on its own.
pub(crate) fn widen_values(
    mut rows: Vec<Vec<Expr>>,
    schema: &DFSchema,
) -> Vec<Vec<Expr>> {
    let width = rows.first().map_or(0, Vec::len);
    for column in 0..width {
        let cells: Vec<Expr> = rows.iter().map(|row| row[column].clone()).collect();
        let widened = widen_operands(cells, schema);
        for (row, cell) in rows.iter_mut().zip(widened) {
            row[column] = cell;
        }
    }
    rows
}

/// Casts the columns of `left` and `right` to their [`wider_type`], before a set
/// operation combines them.
pub fn widen_set_operation_inputs(
    left: LogicalPlan,
    right: LogicalPlan,
) -> Result<(LogicalPlan, LogicalPlan)> {
    let left_fields = left.schema().fields().clone();
    let right_fields = right.schema().fields().clone();
    if left_fields.len() != right_fields.len() {
        // DataFusion reports the mismatch.
        return Ok((left, right));
    }
    let widen: Vec<Option<DataType>> = left_fields
        .iter()
        .zip(right_fields.iter())
        .map(|(l, r)| wider_type([l.data_type(), r.data_type()]))
        .collect();
    if widen.iter().all(Option::is_none) {
        return Ok((left, right));
    }
    Ok((cast_columns(left, &widen)?, cast_columns(right, &widen)?))
}

/// Applies the widening to `expr IN (subquery)`, where `subquery` has one
/// column.
pub(crate) fn widen_in_subquery(
    expr: Expr,
    subquery: Arc<LogicalPlan>,
    schema: &DFSchema,
) -> Result<(Expr, Arc<LogicalPlan>)> {
    let Ok(expr_type) = expr.get_type(schema) else {
        return Ok((expr, subquery));
    };
    let types = [&expr_type, subquery.schema().field(0).data_type()];
    let Some(wider) = wider_type(types) else {
        return Ok((expr, subquery));
    };
    let expr = if is_narrower(&expr_type, &wider) {
        cast(expr, wider.clone())
    } else {
        expr
    };
    let subquery = cast_columns(Arc::unwrap_or_clone(subquery), &[Some(wider)])?;
    Ok((expr, Arc::new(subquery)))
}

/// Projects `plan` with its columns cast to the types in `widen`, keeping their
/// names.
fn cast_columns(plan: LogicalPlan, widen: &[Option<DataType>]) -> Result<LogicalPlan> {
    let schema = Arc::clone(plan.schema());
    let target = |t: &DataType, wider: &Option<DataType>| {
        wider.clone().filter(|wider| is_narrower(t, wider))
    };
    if !schema
        .fields()
        .iter()
        .zip(widen)
        .any(|(f, w)| target(f.data_type(), w).is_some())
    {
        return Ok(plan);
    }
    let projection: Vec<Expr> = schema
        .iter()
        .zip(widen)
        .map(|((qualifier, field), w)| {
            let column = Expr::Column((qualifier, field).into());
            if let Some(wider) = target(field.data_type(), w) {
                Expr::Alias(Alias::new(
                    cast(column, wider),
                    qualifier.cloned(),
                    field.name(),
                ))
            } else {
                column
            }
        })
        .collect();
    LogicalPlanBuilder::from(plan).project(projection)?.build()
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion_expr::lit;

    #[test]
    fn widens_only_decimal_mixed_with_float() {
        let schema = DFSchema::empty();
        let decimal = lit(datafusion_common::ScalarValue::Decimal128(Some(15), 2, 1));
        let widened = widen_operands(vec![lit(1.0f64), decimal.clone()], &schema);
        assert_eq!(widened[1].get_type(&schema).unwrap(), DataType::Float64);

        // DECIMAL with an integer keeps DataFusion's coercion.
        let kept = widen_operands(vec![lit(1i32), decimal.clone()], &schema);
        assert_eq!(kept[1], decimal);

        // Non-numeric operands are left alone.
        let kept = widen_operands(vec![lit("a"), lit(1.0f64), decimal.clone()], &schema);
        assert_eq!(kept[2], decimal);
    }

    #[test]
    fn widens_dates_to_the_type_of_the_timestamp() {
        use arrow::datatypes::TimeUnit::Microsecond;
        let schema = DFSchema::empty();
        let date = lit(datafusion_common::ScalarValue::Date32(Some(1)));
        let local = DataType::Timestamp(Microsecond, None);
        let zoned = DataType::Timestamp(Microsecond, Some("UTC".into()));
        let of = |t: &DataType| cast(lit("2024-01-01"), t.clone());
        for (operands, wider) in [
            (vec![date.clone(), of(&local)], &local),
            (vec![date.clone(), of(&local), of(&zoned)], &zoned),
        ] {
            for widened in widen_operands(operands, &schema) {
                assert_eq!(widened.get_type(&schema).unwrap(), *wider);
            }
        }
        let same = vec![date.clone(), date.clone()];
        assert_eq!(widen_operands(same.clone(), &schema), same);
    }
}
