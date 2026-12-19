// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Plans the operators that datafusion-spark's planner leaves to DataFusion, where DataFusion's
//! give another answer than Spark. SQL and Spark Connect both plan operators with it.
//!
//! datafusion-spark is to have these too (apache/datafusion-spark#126). Remove each one here when
//! this project uses a version that has it.

use datafusion::arrow::datatypes::DataType;
use datafusion::common::DFSchema;
use datafusion::error::Result;
use datafusion::logical_expr::planner::{ExprPlanner, PlannerResult, RawBinaryExpr};
use datafusion::logical_expr::{cast, ExprSchemable};
use datafusion::sql::sqlparser::ast::BinaryOperator;

use crate::functions::{checked_arithmetic, Arithmetic};

#[derive(Debug, Default)]
pub struct SparkOperatorPlanner;

impl ExprPlanner for SparkOperatorPlanner {
    /// `+`, `-` and `*` of integers, which DataFusion wraps on overflow whatever the ANSI mode.
    fn plan_binary_op(
        &self,
        expr: RawBinaryExpr,
        schema: &DFSchema,
    ) -> Result<PlannerResult<RawBinaryExpr>> {
        let op = match expr.op {
            BinaryOperator::Plus => Arithmetic::Add,
            BinaryOperator::Minus => Arithmetic::Subtract,
            BinaryOperator::Multiply => Arithmetic::Multiply,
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
