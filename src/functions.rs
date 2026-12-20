// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Spark functions that datafusion-spark does not have yet, or whose answers differ from Spark's.

use std::sync::{Arc, LazyLock};

use datafusion::arrow::array::{
    Array, ArrayRef, AsArray, Float64Array, GenericListArray, Int64Array, MapArray, NullArray,
    OffsetSizeTrait, StringArray, StructArray, UInt64Builder,
};
use datafusion::arrow::compute;
use datafusion::arrow::compute::kernels::numeric::{
    add, add_wrapping, mul, mul_wrapping, sub, sub_wrapping,
};
use datafusion::arrow::datatypes::{DataType, Field, FieldRef, Float32Type, Float64Type};
use datafusion::arrow::error::ArrowError;
use datafusion::common::cast::{
    as_boolean_array, as_int64_array, as_large_list_array, as_list_array,
};
use datafusion::common::types::{logical_float64, NativeType};
use datafusion::common::utils::take_function_args;
use datafusion::common::{exec_err, plan_err, DataFusionError, Result, ScalarValue};
use datafusion::logical_expr::binary::comparison_coercion;
use datafusion::logical_expr::{
    Coercion, ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl,
    Signature, TypeSignature, TypeSignatureClass, Volatility,
};
use datafusion::physical_expr_common::datum::apply;

use crate::random::{random_string, XorShift};

/// Spark's `rand`.
pub fn rand() -> Arc<ScalarUDF> {
    static RAND: LazyLock<Arc<ScalarUDF>> =
        LazyLock::new(|| Arc::new(ScalarUDF::new_from_impl(Random::new(false))));
    Arc::clone(&RAND)
}

/// A seed for a function called without one.
fn any_seed() -> i64 {
    let now = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH);
    now.map(|d| d.as_nanos() as i64).unwrap_or_default()
}

/// The functions of this module.
pub fn spark_extra_functions() -> Vec<Arc<ScalarUDF>> {
    vec![
        rand(),
        Arc::new(ScalarUDF::new_from_impl(Random::new(true))),
        Arc::new(ScalarUDF::new_from_impl(RandomString {
            signature: Signature::user_defined(Volatility::Volatile),
        })),
        Arc::new(ScalarUDF::new_from_impl(AssertTrue::new())),
        Arc::new(ScalarUDF::new_from_impl(RaiseError::new())),
        Arc::new(ScalarUDF::new_from_impl(Base64::new())),
        Arc::new(ScalarUDF::new_from_impl(Rint::new())),
        Arc::new(ScalarUDF::new_from_impl(Negative::new())),
        Arc::new(ScalarUDF::new_from_impl(ElementAt::new(false))),
        Arc::new(ScalarUDF::new_from_impl(ElementAt::new(true))),
        Arc::new(ScalarUDF::new_from_impl(LeftRight::new(false))),
        Arc::new(ScalarUDF::new_from_impl(LeftRight::new(true))),
        checked_arithmetic(Arithmetic::Add),
        checked_arithmetic(Arithmetic::Subtract),
        checked_arithmetic(Arithmetic::Multiply),
        array_item(),
        Arc::new(ScalarUDF::new_from_impl(ArrayItem::new(true))),
    ]
}

/// The function for `array[index]`.
pub fn array_item() -> Arc<ScalarUDF> {
    Arc::new(ScalarUDF::new_from_impl(ArrayItem::new(false)))
}

/// Spark's `array[index]`: the index counts from 0, and one out of bounds is an error in ANSI
/// mode, and NULL without it.
#[derive(Debug, PartialEq, Eq, Hash)]
struct ArrayItem {
    /// Whether this is Spark's `get`, which returns NULL for an index out of bounds in any mode.
    get: bool,
    signature: Signature,
}

impl ArrayItem {
    fn new(get: bool) -> Self {
        Self {
            get,
            signature: Signature::any(2, Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for ArrayItem {
    fn name(&self) -> &str {
        if self.get {
            "get"
        } else {
            "spark_array_item"
        }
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
        let ansi = !self.get && args.config_options.execution.enable_ansi_mode;
        let arrays = args.args[0].to_array(args.number_rows)?;
        let indexes = args.args[1].to_array(args.number_rows)?;
        let indexes = compute::cast(&indexes, &DataType::Int64)?;
        let indexes = as_int64_array(&indexes)?;
        let position = |index: i64, len: usize| match usize::try_from(index) {
            Ok(i) if i < len => Ok(Some(i)),
            _ if ansi => exec_err!(
                "[INVALID_ARRAY_INDEX] The index {index} is out of bounds. The array has {len} \
                 elements. Use the SQL function `get()` to tolerate accessing element at \
                 invalid index and return NULL instead. SQLSTATE: 22003"
            ),
            _ => Ok(None),
        };
        let items = if let DataType::LargeList(_) = arrays.data_type() {
            take_items(as_large_list_array(&arrays)?, indexes, position)?
        } else {
            take_items(as_list_array(&arrays)?, indexes, position)?
        };
        Ok(ColumnarValue::Array(items))
    }
}

/// The item of each array that `position` gives for its index and the array's length.
fn take_items<O: OffsetSizeTrait>(
    arrays: &GenericListArray<O>,
    indexes: &Int64Array,
    position: impl Fn(i64, usize) -> Result<Option<usize>>,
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
        let item = position(indexes.value(row), len)?;
        positions.append_option(item.map(|i| (start + i) as u64));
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

/// Spark's `rand([seed])` and `randn([seed])`, with Spark's generator. Spark starts it again in
/// each partition, from the seed plus the index of the partition. We start it again in each batch,
/// from the seed, so the values are those of Spark's first partition.
#[derive(Debug, PartialEq, Eq, Hash)]
struct Random {
    gaussian: bool,
    signature: Signature,
    aliases: Vec<String>,
}

impl Random {
    fn new(gaussian: bool) -> Self {
        Self {
            gaussian,
            signature: Signature::user_defined(Volatility::Volatile),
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

    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        match arg_types {
            [] => Ok(vec![]),
            [DataType::Int32 | DataType::Int64 | DataType::Null] => Ok(arg_types.to_vec()),
            [DataType::Int8 | DataType::Int16] => Ok(vec![DataType::Int32]),
            [given] => plan_err!(
                "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] Cannot resolve `{}` due to data type \
                 mismatch: The first parameter requires the (\"INT\" or \"BIGINT\") type, \
                 however it has the type {given}. SQLSTATE: 42K09",
                self.name()
            ),
            _ => plan_err!(
                "[WRONG_NUM_ARGS.WITHOUT_SUGGESTION] The `{}` requires [0, 1] parameters but the \
                 actual number is {}. SQLSTATE: 42605",
                self.name(),
                arg_types.len()
            ),
        }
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
                // Spark takes a NULL seed for 0.
                _ => Some(0),
            },
            Some(ColumnarValue::Array(_)) => {
                return exec_err!("{} takes a constant seed", self.name())
            }
        };
        let mut rng = XorShift::new(seed.unwrap_or_else(any_seed));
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
/// it is false or NULL. Spark Connect gives it Spark's message when the call has none.
#[derive(Debug, PartialEq, Eq, Hash)]
struct AssertTrue {
    signature: Signature,
}

impl AssertTrue {
    fn new() -> Self {
        Self {
            signature: Signature::one_of(
                vec![
                    TypeSignature::Exact(vec![DataType::Boolean]),
                    TypeSignature::Exact(vec![DataType::Boolean, DataType::Utf8]),
                ],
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
        let message = match args.args.get(1) {
            Some(ColumnarValue::Scalar(m)) => m.clone(),
            Some(ColumnarValue::Array(m)) => ScalarValue::try_from_array(m, failed)?,
            None => ScalarValue::from("the condition is not true!"),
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

/// datafusion-spark's `negative`, for which `-NaN` is the same `NaN`. Arrow compares and groups
/// floats by their bits, sign included, and every `NaN` is equal in Spark.
#[derive(Debug, PartialEq, Eq, Hash)]
struct Negative {
    spark: ScalarUDF,
}

impl Negative {
    fn new() -> Self {
        Self {
            spark: datafusion_spark::function::math::negative()
                .as_ref()
                .clone(),
        }
    }
}

impl ScalarUDFImpl for Negative {
    fn name(&self) -> &str {
        "negative"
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

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        Ok(match self.spark.invoke_with_args(args)? {
            ColumnarValue::Scalar(ScalarValue::Float32(Some(x))) if x.is_nan() => {
                ColumnarValue::Scalar(ScalarValue::from(f32::NAN))
            }
            ColumnarValue::Scalar(ScalarValue::Float64(Some(x))) if x.is_nan() => {
                ColumnarValue::Scalar(ScalarValue::from(f64::NAN))
            }
            ColumnarValue::Array(array) => ColumnarValue::Array(match array.data_type() {
                DataType::Float32 => Arc::new(
                    array
                        .as_primitive::<Float32Type>()
                        .unary::<_, Float32Type>(|x| if x.is_nan() { f32::NAN } else { x }),
                ),
                DataType::Float64 => Arc::new(
                    array
                        .as_primitive::<Float64Type>()
                        .unary::<_, Float64Type>(|x| if x.is_nan() { f64::NAN } else { x }),
                ),
                _ => array,
            }),
            other => other,
        })
    }
}

/// Spark's `element_at` and `try_element_at`: the value of a key in a map, or the item of an array,
/// counting from 1, or from the end when the index is negative. In DataFusion `element_at` is
/// another name of `map_extract`, which returns an array of the value, and takes no arrays.
#[derive(Debug, PartialEq, Eq, Hash)]
struct ElementAt {
    /// `try_element_at`, which returns NULL for an index out of bounds in ANSI mode too.
    tolerant: bool,
    signature: Signature,
    map_extract: ScalarUDF,
}

impl ElementAt {
    fn new(tolerant: bool) -> Self {
        Self {
            tolerant,
            signature: Signature::user_defined(Volatility::Immutable),
            map_extract: datafusion::functions_nested::map_extract::map_extract_udf()
                .as_ref()
                .clone(),
        }
    }
}

impl ScalarUDFImpl for ElementAt {
    fn name(&self) -> &str {
        if self.tolerant {
            "try_element_at"
        } else {
            "element_at"
        }
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        let [collection, key] = take_function_args(self.name(), arg_types)?;
        match collection {
            DataType::List(_) | DataType::LargeList(_) | DataType::FixedSizeList(..) => {
                if !key.is_integer() {
                    return plan_err!(
                        "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] The index of {} must be an \
                         integer, not {key}",
                        self.name()
                    );
                }
                let collection = match collection {
                    DataType::FixedSizeList(item, _) => DataType::List(Arc::clone(item)),
                    other => other.clone(),
                };
                Ok(vec![collection, DataType::Int64])
            }
            DataType::Map(entries, sorted) => {
                let DataType::Struct(fields) = entries.data_type() else {
                    return plan_err!("a map without entries: {collection}");
                };
                let map_key = fields[0].data_type();
                let same_kind = key.is_null()
                    || (map_key.is_string() && key.is_string())
                    || (map_key.is_numeric() && key.is_numeric())
                    || map_key.equals_datatype(key);
                let common = if key.is_null() || map_key.is_string() {
                    Some(map_key.clone())
                } else {
                    comparison_coercion(map_key, key)
                };
                let (true, Some(common)) = (same_kind, common) else {
                    return plan_err!(
                        "[DATATYPE_MISMATCH.MAP_FUNCTION_DIFF_TYPES] The key of {} must be of \
                         the type of the map's keys, {map_key}, not {key}",
                        self.name()
                    );
                };
                let key_field = fields[0].as_ref().clone().with_data_type(common.clone());
                let fields = vec![Arc::new(key_field), Arc::clone(&fields[1])];
                let entries = entries
                    .as_ref()
                    .clone()
                    .with_data_type(DataType::Struct(fields.into()));
                Ok(vec![DataType::Map(Arc::new(entries), *sorted), common])
            }
            other => plan_err!(
                "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] {} takes an array or a map, not {other}",
                self.name()
            ),
        }
    }

    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType> {
        match &arg_types[0] {
            DataType::List(item) | DataType::LargeList(item) => Ok(item.data_type().clone()),
            map => match self
                .map_extract
                .return_type(&[map.clone(), arg_types[1].clone()])?
            {
                DataType::List(value) => Ok(value.data_type().clone()),
                other => Ok(other),
            },
        }
    }

    fn invoke_with_args(&self, mut args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let ansi = args.config_options.execution.enable_ansi_mode && !self.tolerant;
        let rows = args.number_rows;
        if matches!(args.args[0].data_type(), DataType::Map(..)) {
            if args.args[1].data_type().is_floating() {
                let maps = args.args[0].to_array(rows)?;
                let maps = maps.as_map();
                let DataType::Map(field, sorted) = maps.data_type() else {
                    unreachable!("the argument is a map")
                };
                let (fields, mut columns, nulls) = maps.entries().clone().into_parts();
                columns[0] = positive_zeros(&columns[0]);
                let maps = MapArray::try_new(
                    Arc::clone(field),
                    maps.offsets().clone(),
                    StructArray::try_new(fields, columns, nulls)?,
                    maps.nulls().cloned(),
                    *sorted,
                )?;
                let keys = positive_zeros(&args.args[1].to_array(rows)?);
                args.args = vec![
                    ColumnarValue::Array(Arc::new(maps)),
                    ColumnarValue::Array(keys),
                ];
            }
            // The values of each map for the key: one, or none if the map does not have it.
            let types = args.args.iter().map(|a| a.data_type()).collect::<Vec<_>>();
            let found = self.map_extract.return_type(&types)?;
            args.return_field = Arc::new(Field::new("values", found, true));
            let found = self.map_extract.invoke_with_args(args)?.to_array(rows)?;
            let first = Int64Array::from_value(0, found.len());
            let value = |_, len| Ok((len > 0).then_some(0));
            let values = take_items(as_list_array(&found)?, &first, value)?;
            return Ok(ColumnarValue::Array(values));
        }
        let position = |index: i64, len: usize| {
            let from_start = match index {
                0 => {
                    return exec_err!(
                        "[INVALID_INDEX_OF_ZERO] The index 0 is invalid. An index shall be either \
                         < 0 or > 0 (the first element has index 1). SQLSTATE: 22003"
                    )
                }
                1.. => index - 1,
                _ => len as i64 + index,
            };
            match usize::try_from(from_start) {
                Ok(i) if i < len => Ok(Some(i)),
                _ if ansi => exec_err!(
                    "[INVALID_ARRAY_INDEX_IN_ELEMENT_AT] The index {index} is out of bounds. The \
                     array has {len} elements. Use `try_element_at` to tolerate accessing element \
                     at invalid index and return NULL instead. SQLSTATE: 22003"
                ),
                _ => Ok(None),
            }
        };
        let arrays = args.args[0].to_array(rows)?;
        let indexes = args.args[1].to_array(rows)?;
        let indexes = as_int64_array(&indexes)?;
        let items = if let DataType::LargeList(_) = arrays.data_type() {
            take_items(as_large_list_array(&arrays)?, indexes, position)?
        } else {
            take_items(as_list_array(&arrays)?, indexes, position)?
        };
        Ok(ColumnarValue::Array(items))
    }
}

/// Floating point `keys` with 0.0 for -0.0, which is the same key in Spark.
fn positive_zeros(keys: &ArrayRef) -> ArrayRef {
    match keys.data_type() {
        DataType::Float32 => Arc::new(
            keys.as_primitive::<Float32Type>()
                .unary::<_, Float32Type>(|x| x + 0.0),
        ),
        DataType::Float64 => Arc::new(
            keys.as_primitive::<Float64Type>()
                .unary::<_, Float64Type>(|x| x + 0.0),
        ),
        _ => Arc::clone(keys),
    }
}

/// DataFusion's `left` and `right`, which are empty for a negative length in Spark. DataFusion
/// leaves out that many characters instead, as PostgreSQL does.
#[derive(Debug, PartialEq, Eq, Hash)]
struct LeftRight {
    datafusion: ScalarUDF,
}

impl LeftRight {
    fn new(right: bool) -> Self {
        let f = if right {
            datafusion::functions::unicode::right()
        } else {
            datafusion::functions::unicode::left()
        };
        Self {
            datafusion: f.as_ref().clone(),
        }
    }
}

impl ScalarUDFImpl for LeftRight {
    fn name(&self) -> &str {
        self.datafusion.name()
    }

    fn signature(&self) -> &Signature {
        self.datafusion.signature()
    }

    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType> {
        self.datafusion.return_type(arg_types)
    }

    fn invoke_with_args(&self, mut args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        args.args[1] = match &args.args[1] {
            ColumnarValue::Scalar(ScalarValue::Int64(Some(n))) => {
                ColumnarValue::Scalar(ScalarValue::from(*n.max(&0)))
            }
            ColumnarValue::Array(n) => {
                let n: Int64Array = as_int64_array(n)?.unary(|n| n.max(0));
                ColumnarValue::Array(Arc::new(n))
            }
            other => other.clone(),
        };
        self.datafusion.invoke_with_args(args)
    }
}

/// Spark's `randstr(length[, seed])`, with the values of Spark's first partition, as [`Random`].
#[derive(Debug, PartialEq, Eq, Hash)]
struct RandomString {
    signature: Signature,
}

impl ScalarUDFImpl for RandomString {
    fn name(&self) -> &str {
        "randstr"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        let types = match arg_types {
            [length] => vec![length],
            [length, seed] => vec![length, seed],
            _ => {
                return plan_err!(
                    "[WRONG_NUM_ARGS.WITHOUT_SUGGESTION] The `randstr` requires [1, 2] parameters \
                     but the actual number is {}. SQLSTATE: 42605",
                    arg_types.len()
                )
            }
        };
        let (names, wanted) = (["length", "seed"], [DataType::Int32, DataType::Int64]);
        let checked = types
            .into_iter()
            .zip(names)
            .zip(wanted)
            .map(|((given, name), wanted)| {
                let integer = given.is_integer() || given.is_null();
                match integer || (name == "length" && given.is_string()) {
                    true => Ok(wanted),
                    false => plan_err!(
                    "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] Cannot resolve `randstr` due to \
                     data type mismatch: The `{name}` requires an integer type, however it has \
                     the type {given}. SQLSTATE: 42K09"
                ),
                }
            });
        checked.collect()
    }

    fn return_type(&self, _: &[DataType]) -> Result<DataType> {
        Ok(DataType::Utf8)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let constant = |i: usize| match args.args.get(i) {
            None => Ok(None),
            Some(ColumnarValue::Scalar(value)) => Ok(Some(value.clone())),
            Some(ColumnarValue::Array(_)) => exec_err!(
                "[DATATYPE_MISMATCH.NON_FOLDABLE_INPUT] The arguments of `randstr` must be \
                 constant. SQLSTATE: 42K09"
            ),
        };
        let length = match constant(0)? {
            Some(ScalarValue::Int32(Some(length))) => length,
            _ => 0,
        };
        let Ok(length) = usize::try_from(length) else {
            return exec_err!(
                "[INVALID_PARAMETER_VALUE.LENGTH] The value of parameter(s) `length` in `randstr` \
                 is invalid: Expects `length` greater than or equal to 0, but got {length}. \
                 SQLSTATE: 22023"
            );
        };
        let seed = match constant(1)? {
            Some(ScalarValue::Int64(seed)) => seed.unwrap_or(0),
            _ => any_seed(),
        };
        let mut rng = XorShift::new(seed);
        let strings = (0..args.number_rows).map(|_| Some(random_string(&mut rng, length)));
        Ok(ColumnarValue::Array(Arc::new(StringArray::from_iter(
            strings,
        ))))
    }
}
