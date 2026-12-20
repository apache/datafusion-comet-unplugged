// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! `try_add`, `try_subtract`, `try_multiply`, `try_divide` and `try_mod`, which return NULL where
//! the operator is an error in ANSI mode.

use std::sync::Arc;

use datafusion::arrow::array::{new_null_array, Decimal256Array, Scalar};
use datafusion::arrow::array::{Array, ArrayRef, AsArray, Int64Builder};
use datafusion::arrow::compute::kernels::{numeric, zip::zip};
use datafusion::arrow::compute::{cast_with_options, kernels::cmp::eq, CastOptions};
use datafusion::arrow::datatypes::{i256, Field, FieldRef};
use datafusion::arrow::datatypes::{DataType, Decimal256Type, Int64Type};
use datafusion::common::{plan_err, DFSchema, Result, ScalarValue};
use datafusion::functions::expr_fn::nullif;
use datafusion::logical_expr::{
    binary_expr, cast, ColumnarValue, Expr, ExprSchemable, Operator, ReturnFieldArgs,
    ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, Volatility,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum Op {
    Add,
    Subtract,
    Multiply,
    Divide,
    Remainder,
}

impl Op {
    const ALL: [Op; 5] = [
        Op::Add,
        Op::Subtract,
        Op::Multiply,
        Op::Divide,
        Op::Remainder,
    ];

    fn name(self) -> &'static str {
        match self {
            Op::Add => "spark_try_add",
            Op::Subtract => "spark_try_subtract",
            Op::Multiply => "spark_try_multiply",
            Op::Divide => "spark_try_divide",
            Op::Remainder => "spark_try_mod",
        }
    }

    fn operator(self) -> Operator {
        match self {
            Op::Add => Operator::Plus,
            Op::Subtract => Operator::Minus,
            Op::Multiply => Operator::Multiply,
            Op::Divide => Operator::Divide,
            Op::Remainder => Operator::Modulo,
        }
    }
}

/// The functions that the calls are planned with, for integers and decimals.
pub fn functions() -> Vec<Arc<ScalarUDF>> {
    Op::ALL.map(function).into()
}

fn function(op: Op) -> Arc<ScalarUDF> {
    Arc::new(ScalarUDF::new_from_impl(TryArithmetic {
        op,
        signature: Signature::any(2, Volatility::Immutable),
    }))
}

pub fn plan(name: &str, left: Expr, right: Expr, schema: &DFSchema) -> Result<Expr> {
    let op = match name {
        "try_add" => Op::Add,
        "try_subtract" => Op::Subtract,
        "try_multiply" => Op::Multiply,
        "try_divide" => Op::Divide,
        _ => Op::Remainder,
    };
    let mut args = [left, right];
    let mut types = [args[0].get_type(schema)?, args[1].get_type(schema)?];
    let operator = |[left, right]: [Expr; 2]| {
        let right = match op {
            Op::Divide | Op::Remainder => nullif(right, datafusion::prelude::lit(0)),
            _ => right,
        };
        Ok(binary_expr(left, op.operator(), right))
    };
    // A string is a number of the kind of the other argument.
    for i in 0..2 {
        if types[i].is_string() || types[i].is_null() {
            let other = &types[1 - i];
            let to = match other {
                t if t.is_null() && types[i].is_null() => DataType::Int32,
                t if types[i].is_null() && t.is_numeric() => t.clone(),
                t if t.is_integer() => DataType::Int64,
                t if t.is_numeric() || t.is_string() => DataType::Float64,
                _ => return operator(args),
            };
            args[i] = cast(args[i].clone(), to.clone());
            types[i] = to;
        }
    }
    if types == [DataType::Date32, DataType::Int32] && matches!(op, Op::Add | Op::Subtract) {
        let [date, days] = args;
        return Ok(match op {
            Op::Add => datafusion_spark::expr_fn::date_add(date, days),
            _ => datafusion_spark::expr_fn::date_sub(date, days),
        });
    }
    if !types.iter().all(DataType::is_numeric) {
        return operator(args);
    }
    let all_integers = types.iter().all(DataType::is_integer);
    let [left, right] = args;
    if types.iter().any(DataType::is_floating) || (op == Op::Divide && all_integers) {
        let single = types == [DataType::Float32, DataType::Float32] && op != Op::Divide;
        let to = if single {
            DataType::Float32
        } else {
            DataType::Float64
        };
        return operator([cast(left, to.clone()), cast(right, to)]);
    }
    Ok(function(op).call(vec![left, right]))
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct TryArithmetic {
    op: Op,
    signature: Signature,
}

/// The precision and scale of a number as a decimal. A constant integer has as many digits as it is
/// long, as in Spark.
fn decimal_type(data_type: &DataType, value: Option<&ScalarValue>) -> Result<(i32, i32)> {
    let digits = |n: i64| (n.unsigned_abs().checked_ilog10().unwrap_or(0) + 1) as i32;
    if let Some(Ok(ScalarValue::Int64(Some(n)))) = value.map(|v| v.cast_to(&DataType::Int64)) {
        if data_type.is_integer() {
            return Ok((digits(n), 0));
        }
    }
    Ok(match data_type {
        DataType::Decimal128(p, s) => (*p as i32, *s as i32),
        DataType::Int8 => (3, 0),
        DataType::Int16 => (5, 0),
        DataType::Int32 => (10, 0),
        DataType::Int64 => (20, 0),
        other => return plan_err!("expected a number, not {other}"),
    })
}

/// The type of the result for decimals, as in Spark's `DecimalPrecision`.
fn result_type(op: Op, (p1, s1): (i32, i32), (p2, s2): (i32, i32)) -> DataType {
    let (precision, scale) = match op {
        Op::Add | Op::Subtract => {
            let scale = s1.max(s2);
            ((p1 - s1).max(p2 - s2) + scale + 1, scale)
        }
        Op::Multiply => (p1 + p2 + 1, s1 + s2),
        Op::Divide => {
            let scale = 6.max(s1 + p2 + 1);
            (p1 - s1 + s2 + scale, scale)
        }
        Op::Remainder => {
            let scale = s1.max(s2);
            ((p1 - s1).min(p2 - s2) + scale, scale)
        }
    };
    if precision <= 38 {
        return DataType::Decimal128(precision as u8, scale as i8);
    }
    // Digits after the point give way to those before it, down to 6.
    let scale = (38 - (precision - scale)).max(scale.min(6));
    DataType::Decimal128(38, scale as i8)
}

const SAFE: CastOptions = CastOptions {
    safe: true,
    format_options: datafusion::arrow::util::display::FormatOptions::new(),
};

fn integers(op: Op, left: &ArrayRef, right: &ArrayRef, to: &DataType) -> Result<ArrayRef> {
    let left = cast_with_options(left, &DataType::Int64, &SAFE)?;
    let right = cast_with_options(right, &DataType::Int64, &SAFE)?;
    let (left, right) = (
        left.as_primitive::<Int64Type>(),
        right.as_primitive::<Int64Type>(),
    );
    let mut out = Int64Builder::with_capacity(left.len());
    for (l, r) in left.iter().zip(right) {
        out.append_option(l.zip(r).and_then(|(l, r)| match op {
            Op::Add => l.checked_add(r),
            Op::Subtract => l.checked_sub(r),
            Op::Multiply => l.checked_mul(r),
            Op::Divide => l.checked_div(r),
            Op::Remainder if r == -1 => Some(0),
            Op::Remainder => l.checked_rem(r),
        }));
    }
    // A result that a smaller type cannot hold is NULL.
    Ok(cast_with_options(&out.finish(), to, &SAFE)?)
}

fn decimals(op: Op, left: &ArrayRef, right: &ArrayRef, to: &DataType) -> Result<ArrayRef> {
    let scale = |t: &DataType| match t {
        DataType::Decimal128(_, s) => *s,
        _ => 0,
    };
    let DataType::Decimal128(_, to_scale) = to else {
        return plan_err!("expected a decimal, not {to}");
    };
    let (s1, s2) = (scale(left.data_type()), scale(right.data_type()));
    // 76 digits hold the exact result of all but the division, which needs one digit more than the
    // result to round.
    let s1 = if op == Op::Divide {
        to_scale + 1 + s2
    } else {
        s1
    };
    let left = cast_with_options(left, &DataType::Decimal256(76, s1), &SAFE)?;
    let right = cast_with_options(right, &DataType::Decimal256(76, s2), &SAFE)?;
    let result = match op {
        Op::Add => numeric::add_wrapping(&left, &right)?,
        Op::Subtract => numeric::sub_wrapping(&left, &right)?,
        Op::Multiply => {
            let (l, r) = (
                left.as_primitive::<Decimal256Type>(),
                right.as_primitive::<Decimal256Type>(),
            );
            let values: Decimal256Array = l
                .iter()
                .zip(r.iter())
                .map(|(l, r): (Option<i256>, Option<i256>)| {
                    l.zip(r).and_then(|(l, r)| l.checked_mul(r))
                })
                .collect();
            Arc::new(values.with_precision_and_scale(76, s1 + s2)?)
        }
        Op::Divide | Op::Remainder => {
            let zero = Decimal256Array::from(vec![i256::ZERO]).with_precision_and_scale(76, s2)?;
            let is_zero = eq(&right, &Scalar::new(&zero))?;
            let null = Scalar::new(new_null_array(right.data_type(), 1));
            let right = zip(&is_zero, &null, &right)?;
            if op == Op::Remainder {
                numeric::rem(&left, &right)?
            } else {
                let (l, r) = (
                    left.as_primitive::<Decimal256Type>(),
                    right.as_primitive::<Decimal256Type>(),
                );
                let values: Decimal256Array = l
                    .iter()
                    .zip(r.iter())
                    .map(|(l, r): (Option<i256>, Option<i256>)| {
                        l.zip(r).and_then(|(l, r)| l.checked_div(r))
                    })
                    .collect();
                Arc::new(values.with_precision_and_scale(76, to_scale + 1)?)
            }
        }
    };
    Ok(cast_with_options(&result, to, &SAFE)?)
}

impl ScalarUDFImpl for TryArithmetic {
    fn name(&self) -> &str {
        self.op.name()
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _: &[DataType]) -> Result<DataType> {
        datafusion::common::internal_err!("the type depends on the values")
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        let [left, right] = args.arg_fields else {
            return plan_err!("{} takes two arguments", self.name());
        };
        let (left, right) = (left.data_type(), right.data_type());
        let data_type = if left.is_integer() && right.is_integer() {
            if left.primitive_width() >= right.primitive_width() {
                left.clone()
            } else {
                right.clone()
            }
        } else {
            result_type(
                self.op,
                decimal_type(left, args.scalar_arguments[0])?,
                decimal_type(right, args.scalar_arguments[1])?,
            )
        };
        Ok(Arc::new(Field::new(self.name(), data_type, true)))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let to = args.return_field.data_type();
        let arrays = ColumnarValue::values_to_arrays(&args.args)?;
        let out = if to.is_integer() {
            integers(self.op, &arrays[0], &arrays[1], to)?
        } else {
            decimals(self.op, &arrays[0], &arrays[1], to)?
        };
        let scalar = args
            .args
            .iter()
            .all(|a| matches!(a, ColumnarValue::Scalar(_)));
        Ok(if scalar {
            ColumnarValue::Scalar(ScalarValue::try_from_array(&out, 0)?)
        } else {
            ColumnarValue::Array(out)
        })
    }
}
