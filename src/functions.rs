// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Spark functions that datafusion-spark does not have yet.

use std::sync::Arc;

use datafusion::arrow::array::{
    Array, ArrayRef, Float64Array, GenericListArray, Int64Array, NullArray, OffsetSizeTrait,
    UInt64Builder,
};
use datafusion::arrow::compute;
use datafusion::arrow::compute::kernels::numeric::{
    add, add_wrapping, mul, mul_wrapping, sub, sub_wrapping,
};
use datafusion::arrow::datatypes::{DataType, Field, FieldRef};
use datafusion::arrow::error::ArrowError;
use datafusion::common::cast::{
    as_boolean_array, as_int64_array, as_large_list_array, as_list_array,
};
use datafusion::common::types::{logical_float64, NativeType};
use datafusion::common::{exec_err, plan_err, DataFusionError, Result, ScalarValue};
use datafusion::logical_expr::{
    Coercion, ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl,
    Signature, TypeSignature, TypeSignatureClass, Volatility,
};
use datafusion::physical_expr_common::datum::apply;

/// The functions of this module.
pub fn spark_extra_functions() -> Vec<Arc<ScalarUDF>> {
    vec![
        Arc::new(ScalarUDF::new_from_impl(Random::new(false))),
        Arc::new(ScalarUDF::new_from_impl(Random::new(true))),
        Arc::new(ScalarUDF::new_from_impl(AssertTrue::new())),
        Arc::new(ScalarUDF::new_from_impl(RaiseError::new())),
        Arc::new(ScalarUDF::new_from_impl(Base64::new())),
        Arc::new(ScalarUDF::new_from_impl(Rint::new())),
        checked_arithmetic(Arithmetic::Add),
        checked_arithmetic(Arithmetic::Subtract),
        checked_arithmetic(Arithmetic::Multiply),
        array_item(),
    ]
}

/// The function for `array[index]`.
pub fn array_item() -> Arc<ScalarUDF> {
    Arc::new(ScalarUDF::new_from_impl(ArrayItem::new()))
}

/// Spark's `array[index]`: the index counts from 0, and one out of bounds is an error in ANSI
/// mode, and NULL without it.
#[derive(Debug, PartialEq, Eq, Hash)]
struct ArrayItem {
    signature: Signature,
}

impl ArrayItem {
    fn new() -> Self {
        Self {
            signature: Signature::any(2, Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for ArrayItem {
    fn name(&self) -> &str {
        "spark_array_item"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType> {
        match &arg_types[0] {
            DataType::List(item) | DataType::LargeList(item) => Ok(item.data_type().clone()),
            other => plan_err!("{} takes an array, not {other}", self.name()),
        }
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let ansi = args.config_options.execution.enable_ansi_mode;
        let arrays = args.args[0].to_array(args.number_rows)?;
        let indexes = args.args[1].to_array(args.number_rows)?;
        let indexes = compute::cast(&indexes, &DataType::Int64)?;
        let indexes = as_int64_array(&indexes)?;
        let items = if let DataType::LargeList(_) = arrays.data_type() {
            take_items(as_large_list_array(&arrays)?, indexes, ansi)?
        } else {
            take_items(as_list_array(&arrays)?, indexes, ansi)?
        };
        Ok(ColumnarValue::Array(items))
    }
}

fn take_items<O: OffsetSizeTrait>(
    arrays: &GenericListArray<O>,
    indexes: &Int64Array,
    ansi: bool,
) -> Result<ArrayRef> {
    let offsets = arrays.value_offsets();
    let mut positions = UInt64Builder::with_capacity(arrays.len());
    for row in 0..arrays.len() {
        if arrays.is_null(row) || indexes.is_null(row) {
            positions.append_null();
            continue;
        }
        let start = offsets[row].as_usize();
        let len = offsets[row + 1].as_usize() - start;
        let index = indexes.value(row);
        match usize::try_from(index) {
            Ok(i) if i < len => positions.append_value((start + i) as u64),
            _ if ansi => {
                return exec_err!(
                    "[INVALID_ARRAY_INDEX] The index {index} is out of bounds. The array has {len} \
                     elements. Use the SQL function `get()` to tolerate accessing element at \
                     invalid index and return NULL instead. SQLSTATE: 22003"
                )
            }
            _ => positions.append_null(),
        }
    }
    Ok(compute::take(arrays.values(), &positions.finish(), None)?)
}

/// Arithmetic that [`crate::planner`] plans with a function.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Arithmetic {
    Add,
    Subtract,
    Multiply,
}

/// The function for `op` on two integers of the same type.
pub fn checked_arithmetic(op: Arithmetic) -> Arc<ScalarUDF> {
    Arc::new(ScalarUDF::new_from_impl(CheckedArithmetic::new(op)))
}

/// Integer arithmetic that gives an error on overflow in ANSI mode, and wraps without it.
#[derive(Debug, PartialEq, Eq, Hash)]
struct CheckedArithmetic {
    op: Arithmetic,
    signature: Signature,
}

impl CheckedArithmetic {
    fn new(op: Arithmetic) -> Self {
        let integers = [
            DataType::Int8,
            DataType::Int16,
            DataType::Int32,
            DataType::Int64,
        ];
        Self {
            op,
            signature: Signature::uniform(2, integers.to_vec(), Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for CheckedArithmetic {
    fn name(&self) -> &str {
        match self.op {
            Arithmetic::Add => "spark_add",
            Arithmetic::Subtract => "spark_subtract",
            Arithmetic::Multiply => "spark_multiply",
        }
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType> {
        Ok(arg_types[0].clone())
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let ansi = args.config_options.execution.enable_ansi_mode;
        let [left, right] = args.args.as_slice() else {
            return exec_err!("{} takes two arguments", self.name());
        };
        let data_type = left.data_type();
        let result = apply(left, right, |l, r| match (self.op, ansi) {
            (Arithmetic::Add, true) => add(l, r),
            (Arithmetic::Add, false) => add_wrapping(l, r),
            (Arithmetic::Subtract, true) => sub(l, r),
            (Arithmetic::Subtract, false) => sub_wrapping(l, r),
            (Arithmetic::Multiply, true) => mul(l, r),
            (Arithmetic::Multiply, false) => mul_wrapping(l, r),
        });
        result.map_err(|e| match e.find_root() {
            DataFusionError::ArrowError(a, _)
                if matches!(a.as_ref(), ArrowError::ArithmeticOverflow(_)) =>
            {
                overflow(self.op, &data_type)
            }
            _ => e,
        })
    }
}

/// Spark's error for integer arithmetic that overflows.
fn overflow(op: Arithmetic, data_type: &DataType) -> DataFusionError {
    let instead = match op {
        Arithmetic::Add => "try_add",
        Arithmetic::Subtract => "try_subtract",
        Arithmetic::Multiply => "try_multiply",
    };
    let name = match data_type {
        DataType::Int8 => "byte",
        DataType::Int16 => "short",
        DataType::Int32 => "integer",
        _ => "long",
    };
    ArrowError::ArithmeticOverflow(format!(
        "[ARITHMETIC_OVERFLOW] {name} overflow. Use '{instead}' to tolerate overflow and return \
         NULL instead. SQLSTATE: 22003"
    ))
    .into()
}

/// The error class Spark gives an error that `raise_error` or `assert_true` raises.
pub const USER_RAISED_EXCEPTION: &str = "[USER_RAISED_EXCEPTION]";

/// A splitmix64 generator.
struct SplitMix(u64);

impl SplitMix {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }

    /// Uniform in [0, 1).
    fn next_double(&mut self) -> f64 {
        (self.next() >> 11) as f64 / (1u64 << 53) as f64
    }

    /// Standard normal, by the Box-Muller transform.
    fn next_gaussian(&mut self) -> f64 {
        let u1 = 1.0 - self.next_double();
        let u2 = self.next_double();
        (-2.0 * u1.ln()).sqrt() * (std::f64::consts::TAU * u2).cos()
    }
}

/// Spark's `rand([seed])` and `randn([seed])`. With a seed, each batch gives the same values on
/// every run. The values come from a different generator than Spark's, so they do not match
/// Spark's for the same seed, and each batch starts the sequence again from the seed.
#[derive(Debug, PartialEq, Eq, Hash)]
struct Random {
    gaussian: bool,
    signature: Signature,
    aliases: Vec<String>,
}

impl Random {
    fn new(gaussian: bool) -> Self {
        let seeds = [DataType::Int64, DataType::Int32, DataType::Null];
        let mut signatures = vec![TypeSignature::Nullary];
        signatures.extend(seeds.into_iter().map(|t| TypeSignature::Exact(vec![t])));
        Self {
            gaussian,
            signature: Signature::one_of(signatures, Volatility::Volatile),
            aliases: if gaussian {
                vec![]
            } else {
                vec!["random".into()]
            },
        }
    }
}

impl ScalarUDFImpl for Random {
    fn name(&self) -> &str {
        if self.gaussian {
            "randn"
        } else {
            "rand"
        }
    }

    fn aliases(&self) -> &[String] {
        &self.aliases
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _: &[DataType]) -> Result<DataType> {
        Ok(DataType::Float64)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let seed = match args.args.first() {
            None => None,
            Some(ColumnarValue::Scalar(s)) => match s {
                ScalarValue::Int64(v) => *v,
                ScalarValue::Int32(v) => v.map(i64::from),
                _ => None,
            },
            Some(ColumnarValue::Array(_)) => {
                return exec_err!("{} takes a constant seed", self.name())
            }
        };
        let seed = seed.map(|s| s as u64).unwrap_or_else(|| {
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.as_nanos() as u64)
                .unwrap_or_default()
        });
        let mut rng = SplitMix(seed);
        let n = args.number_rows;
        let values = if self.gaussian {
            Float64Array::from_iter_values((0..n).map(|_| rng.next_gaussian()))
        } else {
            Float64Array::from_iter_values((0..n).map(|_| rng.next_double()))
        };
        Ok(ColumnarValue::Array(Arc::new(values)))
    }
}

/// Spark's `assert_true(condition, message)`: NULL where the condition is true, an error where
/// it is false or NULL. The planner gives it Spark's message when the call has none.
#[derive(Debug, PartialEq, Eq, Hash)]
struct AssertTrue {
    signature: Signature,
}

impl AssertTrue {
    fn new() -> Self {
        Self {
            signature: Signature::exact(
                vec![DataType::Boolean, DataType::Utf8],
                Volatility::Volatile,
            ),
        }
    }
}

impl ScalarUDFImpl for AssertTrue {
    fn name(&self) -> &str {
        "assert_true"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _: &[DataType]) -> Result<DataType> {
        Ok(DataType::Null)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let n = args.number_rows;
        let conditions = args.args[0].to_array(n)?;
        let conditions = as_boolean_array(&conditions)?;
        if conditions.null_count() == 0 && conditions.true_count() == n {
            return Ok(ColumnarValue::Array(Arc::new(NullArray::new(n))));
        }
        let Some(failed) = (0..n).find(|&i| conditions.is_null(i) || !conditions.value(i)) else {
            return Ok(ColumnarValue::Array(Arc::new(NullArray::new(n))));
        };
        let message = match &args.args[1] {
            ColumnarValue::Scalar(m) => m.clone(),
            ColumnarValue::Array(m) => ScalarValue::try_from_array(m, failed)?,
        };
        exec_err!("{USER_RAISED_EXCEPTION} {message}")
    }
}

/// Spark's `raise_error(message)`.
#[derive(Debug, PartialEq, Eq, Hash)]
struct RaiseError {
    signature: Signature,
}

impl RaiseError {
    fn new() -> Self {
        Self {
            signature: Signature::exact(vec![DataType::Utf8], Volatility::Volatile),
        }
    }
}

impl ScalarUDFImpl for RaiseError {
    fn name(&self) -> &str {
        "raise_error"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _: &[DataType]) -> Result<DataType> {
        Ok(DataType::Null)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        if args.number_rows == 0 {
            return Ok(ColumnarValue::Array(Arc::new(NullArray::new(0))));
        }
        let messages = ColumnarValue::values_to_arrays(&args.args)?;
        let message = ScalarValue::try_from_array(&messages[0], 0)?;
        exec_err!("{USER_RAISED_EXCEPTION} {message}")
    }
}

/// Spark's `base64`, as datafusion-spark's, but calling DataFusion's `encode` itself.
/// datafusion-spark's `base64` simplifies to a call of `encode` by name, and Ballista sends a
/// plan's functions by name: on an executor, `encode` is Spark's `encode`, which takes a charset
/// (apache/datafusion-spark#501).
#[derive(Debug, PartialEq, Eq, Hash)]
struct Base64 {
    spark: ScalarUDF,
    encode: ScalarUDF,
}

impl Base64 {
    fn new() -> Self {
        Self {
            spark: ScalarUDF::new_from_impl(
                datafusion_spark::function::string::base64::SparkBase64::new(),
            ),
            encode: datafusion::functions::encoding::encode().as_ref().clone(),
        }
    }
}

impl ScalarUDFImpl for Base64 {
    fn name(&self) -> &str {
        "base64"
    }

    fn signature(&self) -> &Signature {
        self.spark.signature()
    }

    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType> {
        self.spark.return_type(arg_types)
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs<'_>) -> Result<FieldRef> {
        self.spark.return_field_from_args(args)
    }

    fn invoke_with_args(&self, mut args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        args.args.push(ColumnarValue::Scalar(ScalarValue::Utf8(Some(
            "base64pad".into(),
        ))));
        args.arg_fields
            .push(Arc::new(Field::new("method", DataType::Utf8, false)));
        self.encode.invoke_with_args(args)
    }
}

/// datafusion-spark's `rint`, with its argument cast to a double. It takes a decimal, such as the
/// literal `2.5`, but then fails on it.
#[derive(Debug, PartialEq, Eq, Hash)]
struct Rint {
    spark: ScalarUDF,
    signature: Signature,
}

impl Rint {
    fn new() -> Self {
        Self {
            spark: datafusion_spark::function::math::rint().as_ref().clone(),
            signature: Signature::coercible(
                vec![Coercion::new_implicit(
                    TypeSignatureClass::Native(logical_float64()),
                    vec![TypeSignatureClass::Numeric],
                    NativeType::Float64,
                )],
                Volatility::Immutable,
            ),
        }
    }
}

impl ScalarUDFImpl for Rint {
    fn name(&self) -> &str {
        "rint"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType> {
        self.spark.return_type(arg_types)
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs<'_>) -> Result<FieldRef> {
        self.spark.return_field_from_args(args)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        self.spark.invoke_with_args(args)
    }
}
