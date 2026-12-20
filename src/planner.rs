// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Plans the operators that datafusion-spark's planner leaves to DataFusion, where DataFusion's
//! give another answer than Spark. SQL and Spark Connect both plan operators with it.
//!
//! datafusion-spark is to have these too (apache/datafusion-spark#126 and
//! apache/datafusion-spark#518). Remove each one here when
//! this project uses a version that has it.

use datafusion::arrow::datatypes::DataType;
use datafusion::common::{plan_err, DFSchema, ScalarValue};
use datafusion::error::Result;
use datafusion::logical_expr::expr::{
    AggregateFunction, NullTreatment, WindowFunction, WindowFunctionParams,
};
use datafusion::logical_expr::planner::{
    ExprPlanner, PlannerResult, RawAggregateExpr, RawBinaryExpr, RawFieldAccessExpr, RawWindowExpr,
};
use datafusion::logical_expr::{cast, lit, Expr, ExprSchemable, GetFieldAccess};
use datafusion::sql::sqlparser::ast::BinaryOperator;

use crate::functions::{array_item, checked_arithmetic, Arithmetic};
use crate::interval;

#[derive(Debug, Default)]
pub struct SparkOperatorPlanner;

impl ExprPlanner for SparkOperatorPlanner {
    /// `map(k1, v1, ...)`, which does with keys that are the same what the settings say. DataFusion's
    /// always fails for them.
    fn plan_make_map(&self, args: Vec<Expr>) -> Result<PlannerResult<Vec<Expr>>> {
        // An empty map has no types, which DataFusion's planner takes care of.
        if args.is_empty() || !args.len().is_multiple_of(2) {
            return Ok(PlannerResult::Original(args));
        }
        let (keys, values): (Vec<_>, Vec<_>) =
            args.into_iter().enumerate().partition(|(i, _)| i % 2 == 0);
        let array = |items: Vec<(usize, Expr)>| {
            let items = items.into_iter().map(|(_, e)| e);
            datafusion::functions_nested::expr_fn::make_array(items.collect())
        };
        Ok(PlannerResult::Planned(
            datafusion_spark::function::map::map_from_arrays()
                .call(vec![array(keys), array(values)]),
        ))
    }

    /// `+`, `-` and `*` of integers, which DataFusion wraps on overflow whatever the ANSI mode, and
    /// `%`, for which a zero divisor is an error in ANSI mode, and gives NULL without it.
    fn plan_binary_op(
        &self,
        mut expr: RawBinaryExpr,
        schema: &DFSchema,
    ) -> Result<PlannerResult<RawBinaryExpr>> {
        use BinaryOperator::{Divide, Minus, Modulo, Multiply, Plus};
        if let Some(planned) = interval::plan(&expr.op, &expr.left, &expr.right, schema)? {
            return Ok(PlannerResult::Planned(planned));
        }
        if matches!(expr.op, Plus | Minus | Multiply | Divide | Modulo) {
            let types = (expr.left.get_type(schema)?, expr.right.get_type(schema)?);
            if types.0.is_string() && types.1.is_numeric() {
                expr.left = cast(expr.left, number_type(&types.1));
            } else if types.1.is_string() && types.0.is_numeric() {
                expr.right = cast(expr.right, number_type(&types.0));
            }
        }
        let op = match expr.op {
            BinaryOperator::Plus => Arithmetic::Add,
            BinaryOperator::Minus => Arithmetic::Subtract,
            BinaryOperator::Multiply => Arithmetic::Multiply,
            BinaryOperator::Modulo => {
                // Arrow has Spark's type for the remainder of decimals, and the function does not.
                let applies = |t: &DataType| t.is_signed_integer() || t.is_floating();
                return Ok(
                    if applies(&expr.left.get_type(schema)?)
                        && applies(&expr.right.get_type(schema)?)
                    {
                        let args = vec![expr.left, expr.right];
                        PlannerResult::Planned(
                            datafusion_spark::function::math::modulus().call(args),
                        )
                    } else {
                        PlannerResult::Original(expr)
                    },
                );
            }
            _ => return Ok(PlannerResult::Original(expr)),
        };
        let left = expr.left.get_type(schema)?;
        let right = expr.right.get_type(schema)?;
        let Some(wider) = wider_integer(&left, &right) else {
            return Ok(PlannerResult::Original(expr));
        };
        let to_wider = |e, t: DataType| {
            if t == wider {
                e
            } else {
                cast(e, wider.clone())
            }
        };
        let args = vec![to_wider(expr.left, left), to_wider(expr.right, right)];
        Ok(PlannerResult::Planned(checked_arithmetic(op).call(args)))
    }

    /// Spark's `ignoreNulls` argument, and the types of Spark's counts, which DataFusion has
    /// unsigned.
    fn plan_aggregate(
        &self,
        mut expr: RawAggregateExpr,
    ) -> Result<PlannerResult<RawAggregateExpr>> {
        let name = expr.func.name().to_string();
        take_ignore_nulls(&name, &mut expr.args, &mut expr.null_treatment)?;
        if name == "string_agg" && expr.args.len() == 1 {
            expr.args.push(lit(""));
        }
        // The error that is allowed, which DataFusion does not let one choose.
        if name == "approx_distinct" {
            expr.args.truncate(1);
        }
        let Some(signed) = signed_type(&name) else {
            return Ok(PlannerResult::Original(expr));
        };
        Ok(PlannerResult::Planned(cast(
            Expr::AggregateFunction(AggregateFunction::new_udf(
                expr.func,
                expr.args,
                expr.distinct,
                expr.filter,
                expr.order_by,
                expr.null_treatment,
            )),
            signed,
        )))
    }

    /// As [`Self::plan_aggregate`].
    fn plan_window(&self, mut expr: RawWindowExpr) -> Result<PlannerResult<RawWindowExpr>> {
        let name = expr.func_def.name().to_string();
        take_ignore_nulls(&name, &mut expr.args, &mut expr.null_treatment)?;
        let Some(signed) = signed_type(&name) else {
            return Ok(PlannerResult::Original(expr));
        };
        let window = Expr::from(WindowFunction {
            fun: expr.func_def,
            params: WindowFunctionParams {
                args: expr.args,
                partition_by: expr.partition_by,
                order_by: expr.order_by,
                window_frame: expr.window_frame,
                filter: expr.filter,
                null_treatment: expr.null_treatment,
                distinct: expr.distinct,
            },
        });
        Ok(PlannerResult::Planned(cast(window, signed)))
    }

    /// `array[index]`, which DataFusion counts from 1, and from the end when it is negative.
    fn plan_field_access(
        &self,
        access: RawFieldAccessExpr,
        schema: &DFSchema,
    ) -> Result<PlannerResult<RawFieldAccessExpr>> {
        let GetFieldAccess::ListIndex { key } = &access.field_access else {
            return Ok(PlannerResult::Original(access));
        };
        let array = match access.expr.get_type(schema)? {
            DataType::List(_) | DataType::LargeList(_) => access.expr.clone(),
            DataType::FixedSizeList(item, _) => cast(access.expr.clone(), DataType::List(item)),
            _ => return Ok(PlannerResult::Original(access)),
        };
        let index_type = key.get_type(schema)?;
        if !index_type.is_integer() && !index_type.is_null() {
            return plan_err!(
                "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] The index of an array must be an \
                 integer, not {index_type}"
            );
        }
        let args = vec![array, key.as_ref().clone()];
        Ok(PlannerResult::Planned(array_item().call(args)))
    }
}

/// Spark's type of a function that returns an unsigned integer in DataFusion.
fn signed_type(name: &str) -> Option<DataType> {
    Some(match name {
        "approx_distinct" | "regr_count" => DataType::Int64,
        "row_number" | "rank" | "dense_rank" | "ntile" => DataType::Int32,
        "grouping" => DataType::Int8,
        _ => return None,
    })
}

/// `first(x, true)` is `first(x) IGNORE NULLS`.
fn take_ignore_nulls(
    name: &str,
    args: &mut Vec<Expr>,
    null_treatment: &mut Option<NullTreatment>,
) -> Result<()> {
    if !matches!(name, "first_value" | "last_value") || args.len() != 2 {
        return Ok(());
    }
    match args.pop() {
        Some(Expr::Literal(ScalarValue::Boolean(Some(ignore)), _)) => {
            if ignore {
                *null_treatment = Some(NullTreatment::IgnoreNulls);
            }
            Ok(())
        }
        _ => plan_err!(
            "[DATATYPE_MISMATCH.NON_FOLDABLE_INPUT] The argument `ignoreNulls` of {name} must be a \
             constant boolean. SQLSTATE: 42K09"
        ),
    }
}

/// What a string becomes in arithmetic with a number, in ANSI mode.
fn number_type(other: &DataType) -> DataType {
    if other.is_integer() {
        DataType::Int64
    } else {
        DataType::Float64
    }
}

/// The wider of two of Spark's integer types, which is the type of their arithmetic.
fn wider_integer(a: &DataType, b: &DataType) -> Option<DataType> {
    if !a.is_signed_integer() || !b.is_signed_integer() {
        return None;
    }
    Some(if a.primitive_width() >= b.primitive_width() {
        a.clone()
    } else {
        b.clone()
    })
}
