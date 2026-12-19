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
use datafusion::common::{plan_err, DFSchema};
use datafusion::error::Result;
use datafusion::logical_expr::planner::{
    ExprPlanner, PlannerResult, RawBinaryExpr, RawFieldAccessExpr,
};
use datafusion::logical_expr::{cast, ExprSchemable, GetFieldAccess};
use datafusion::sql::sqlparser::ast::BinaryOperator;

use crate::functions::{array_item, checked_arithmetic, Arithmetic};

#[derive(Debug, Default)]
pub struct SparkOperatorPlanner;

impl ExprPlanner for SparkOperatorPlanner {
    /// `+`, `-` and `*` of integers, which DataFusion wraps on overflow whatever the ANSI mode, and
    /// `%`, for which a zero divisor is an error in ANSI mode, and gives NULL without it.
    fn plan_binary_op(
        &self,
        expr: RawBinaryExpr,
        schema: &DFSchema,
    ) -> Result<PlannerResult<RawBinaryExpr>> {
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
