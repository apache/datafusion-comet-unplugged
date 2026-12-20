// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Spark-compatible `array_max` and `array_min`.

use crate::function::float_normalize::normalize_array;
use crate::function::nullability::{SparkNullability, spark_nullability};
use crate::function::type_coercion::{is_orderable, spark_sql_type};
use arrow::array::{
    Array, ArrayRef, ArrowPrimitiveType, AsArray, GenericListArray, OffsetSizeTrait,
    PrimitiveArray, UInt64Array, make_comparator, new_null_array,
};
use arrow::compute::{SortOptions, take};
use arrow::datatypes::{
    DataType, Date32Type, Decimal128Type, Field, FieldRef, Float32Type, Float64Type,
    Int8Type, Int16Type, Int32Type, Int64Type, TimeUnit, TimestampMicrosecondType,
    TimestampMillisecondType, TimestampNanosecondType, TimestampSecondType,
};
use datafusion_common::utils::take_function_args;
use datafusion_common::{Result, ScalarValue, exec_err, plan_err};
use datafusion_expr::{
    ColumnarValue, Documentation, ScalarFunctionArgs, ScalarUDFImpl, Signature,
    Volatility,
};
use datafusion_macros::user_doc;
use std::cmp::Ordering;
use std::sync::Arc;

/// Spark's `ArrayMax` and `ArrayMin` are null-intolerant and always nullable, because an
/// empty array returns NULL.
const NULLABILITY: SparkNullability = SparkNullability::null_intolerant_always_nullable();

/// Spark-compatible `array_max` expression.
///
/// <https://spark.apache.org/docs/latest/api/sql/index.html#array_max>
#[user_doc(
    doc_section(label = "Array Functions"),
    description = "Returns the maximum element of the array, using Spark's ordering. NULL \
        elements are skipped, and an empty array or an array of only NULL elements returns \
        NULL. For floating point values, also inside nested arrays and structs, NaN is \
        greater than every other value, including infinity, and -0.0 is equal to 0.0. On a \
        tie the first of the tied elements is returned as it is, so the sign of a zero and the \
        bits of a NaN are kept. Strings and binary values compare bytewise. Arrays compare \
        element by element and then by length, and structs compare field by field; NULLs \
        nested inside them sort before other values. Map and INTERVAL elements, at any \
        depth, are an error, as in Spark. DataFusion's built-in of the same name differs: it \
        orders -0.0 before 0.0 rather than returning the first of them, sorts NULLs nested \
        inside arrays and structs after other values, rejects a NULL argument at planning \
        instead of returning NULL, and fails at execution on map elements.",
    syntax_example = "array_max(array)",
    sql_example = r#"```sql
> SELECT array_max(array(1, 20, NULL, 3));
20
```"#,
    argument(name = "array", description = "Array expression. NULL returns NULL.")
)]
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct SparkArrayMax {
    signature: Signature,
}

impl Default for SparkArrayMax {
    fn default() -> Self {
        Self::new()
    }
}

impl SparkArrayMax {
    pub fn new() -> Self {
        Self {
            signature: Signature::user_defined(Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for SparkArrayMax {
    fn name(&self) -> &str {
        "array_max"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType> {
        element_type(self.name(), arg_types)
    }

    spark_nullability!(NULLABILITY, return_type);

    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        coerce_array(self.name(), arg_types)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        invoke(self.name(), args, Ordering::Greater)
    }

    fn documentation(&self) -> Option<&Documentation> {
        self.doc()
    }
}

/// Spark-compatible `array_min` expression.
///
/// <https://spark.apache.org/docs/latest/api/sql/index.html#array_min>
#[user_doc(
    doc_section(label = "Array Functions"),
    description = "Returns the minimum element of the array, using Spark's ordering. NULL \
        elements are skipped, and an empty array or an array of only NULL elements returns \
        NULL. For floating point values, also inside nested arrays and structs, NaN is \
        greater than every other value, including infinity, and -0.0 is equal to 0.0. On a \
        tie the first of the tied elements is returned as it is, so the sign of a zero and the \
        bits of a NaN are kept. Strings and binary values compare bytewise. Arrays compare \
        element by element and then by length, and structs compare field by field; NULLs \
        nested inside them sort before other values. Map and INTERVAL elements, at any \
        depth, are an error, as in Spark. DataFusion's built-in of the same name differs: it \
        orders -0.0 before 0.0 rather than returning the first of them, sorts NULLs nested \
        inside arrays and structs after other values, rejects a NULL argument at planning \
        instead of returning NULL, and fails at execution on map elements.",
    syntax_example = "array_min(array)",
    sql_example = r#"```sql
> SELECT array_min(array(1, 20, NULL, 3));
1
```"#,
    argument(name = "array", description = "Array expression. NULL returns NULL.")
)]
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct SparkArrayMin {
    signature: Signature,
}

impl Default for SparkArrayMin {
    fn default() -> Self {
        Self::new()
    }
}

impl SparkArrayMin {
    pub fn new() -> Self {
        Self {
            signature: Signature::user_defined(Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for SparkArrayMin {
    fn name(&self) -> &str {
        "array_min"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType> {
        element_type(self.name(), arg_types)
    }

    spark_nullability!(NULLABILITY, return_type);

    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        coerce_array(self.name(), arg_types)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        invoke(self.name(), args, Ordering::Less)
    }

    fn documentation(&self) -> Option<&Documentation> {
        self.doc()
    }
}

/// The element type of the array argument. A NULL-typed argument, which Spark accepts,
/// returns the NULL type.
fn element_type(name: &str, arg_types: &[DataType]) -> Result<DataType> {
    let [array] = take_function_args(name, arg_types)?;
    match array {
        DataType::Null => Ok(DataType::Null),
        DataType::List(field)
        | DataType::LargeList(field)
        | DataType::FixedSizeList(field, _) => Ok(field.data_type().clone()),
        other => unexpected_input_type(name, other),
    }
}

/// Accepts the argument types that Spark's `ArrayMax` and `ArrayMin` accept: an array of an
/// orderable type, or NULL. Fixed-size lists are cast to lists, and dictionary-encoded
/// elements to their value type.
pub(super) fn coerce_array(name: &str, arg_types: &[DataType]) -> Result<Vec<DataType>> {
    let [array] = take_function_args(name, arg_types)?;
    let coerced = match array {
        DataType::Null => DataType::Null,
        DataType::List(field) => DataType::List(decode_field(field)),
        DataType::LargeList(field) => DataType::LargeList(decode_field(field)),
        DataType::FixedSizeList(field, _) => DataType::List(Arc::new(Field::new(
            field.name(),
            decode_dictionaries(field.data_type()),
            true,
        ))),
        other => return unexpected_input_type(name, other),
    };
    let element = element_type(name, std::slice::from_ref(&coerced))?;
    if !is_orderable(&element) {
        return plan_err!(
            "[DATATYPE_MISMATCH.INVALID_ORDERING_TYPE] The `{name}` does not support \
             ordering on type \"{}\". SQLSTATE: 42K09",
            spark_sql_type(&element)
        );
    }
    Ok(vec![coerced])
}

/// Replaces every dictionary type, at any depth of list and struct, with its value type.
/// Spark has no dictionary types, but engines built on these functions pass
/// dictionary-encoded columns. The typed path and the float normalization of the generic
/// path do not look inside dictionaries, so `-0.0` would otherwise order below `0.0`.
fn decode_dictionaries(data_type: &DataType) -> DataType {
    match data_type {
        DataType::Dictionary(_, value) => decode_dictionaries(value),
        DataType::List(field) => DataType::List(decode_field(field)),
        DataType::LargeList(field) => DataType::LargeList(decode_field(field)),
        DataType::FixedSizeList(field, size) => {
            DataType::FixedSizeList(decode_field(field), *size)
        }
        DataType::Struct(fields) => {
            DataType::Struct(fields.iter().map(decode_field).collect())
        }
        other => other.clone(),
    }
}

fn decode_field(field: &FieldRef) -> FieldRef {
    Arc::new(
        field
            .as_ref()
            .clone()
            .with_data_type(decode_dictionaries(field.data_type())),
    )
}

fn unexpected_input_type<T>(name: &str, data_type: &DataType) -> Result<T> {
    plan_err!(
        "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] The first parameter of `{name}` \
         requires the \"ARRAY\" type, however it has the type \"{}\". SQLSTATE: 42K09",
        spark_sql_type(data_type)
    )
}

fn invoke(
    name: &str,
    args: ScalarFunctionArgs,
    target: Ordering,
) -> Result<ColumnarValue> {
    let [arg] = take_function_args(name, &args.args)?;
    let element_type = args.return_field.data_type();
    let array = match arg {
        ColumnarValue::Array(array) => Arc::clone(array),
        ColumnarValue::Scalar(scalar) => scalar.to_array()?,
    };

    let result = match array.data_type() {
        DataType::Null => new_null_array(element_type, array.len()),
        // All the elements are NULL, so every result is NULL.
        _ if element_type.is_null() => new_null_array(element_type, array.len()),
        DataType::List(_) => extrema(array.as_list::<i32>(), target)?,
        DataType::LargeList(_) => extrema(array.as_list::<i64>(), target)?,
        other => return exec_err!("{name} does not support type {other}"),
    };

    if matches!(arg, ColumnarValue::Scalar(_)) {
        Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(
            &result, 0,
        )?))
    } else {
        Ok(ColumnarValue::Array(result))
    }
}

/// Returns, for each list, its first non-NULL element that no other element orders
/// `target` of, or NULL when the list is NULL, empty, or holds only NULL elements.
fn extrema<O: OffsetSizeTrait>(
    list: &GenericListArray<O>,
    target: Ordering,
) -> Result<ArrayRef> {
    let offsets = list.offsets();
    // Only the values that this (possibly sliced) list refers to are compared.
    let base = offsets[0].as_usize();
    let len = offsets[offsets.len() - 1].as_usize() - base;
    let values = list.values().slice(base, len);

    // Primitive elements take a typed path: no copy of the values, no type-erased comparator
    // and no `take`.
    macro_rules! primitive {
        ($t:ty, $cmp:expr) => {
            return Ok(Arc::new(primitive_extrema::<$t, O>(
                list,
                values.as_primitive::<$t>(),
                base,
                target,
                $cmp,
            )))
        };
    }
    macro_rules! ordered {
        ($t:ty) => {
            primitive!($t, |a, b| a.cmp(&b))
        };
    }
    match values.data_type() {
        DataType::Int8 => ordered!(Int8Type),
        DataType::Int16 => ordered!(Int16Type),
        DataType::Int32 => ordered!(Int32Type),
        DataType::Int64 => ordered!(Int64Type),
        DataType::Decimal128(_, _) => ordered!(Decimal128Type),
        DataType::Date32 => ordered!(Date32Type),
        DataType::Timestamp(TimeUnit::Second, _) => ordered!(TimestampSecondType),
        DataType::Timestamp(TimeUnit::Millisecond, _) => {
            ordered!(TimestampMillisecondType)
        }
        DataType::Timestamp(TimeUnit::Microsecond, _) => {
            ordered!(TimestampMicrosecondType)
        }
        DataType::Timestamp(TimeUnit::Nanosecond, _) => {
            ordered!(TimestampNanosecondType)
        }
        DataType::Float32 => primitive!(Float32Type, spark_float_cmp),
        DataType::Float64 => primitive!(Float64Type, spark_float_cmp),
        _ => {}
    }

    generic_extrema(list, &values, base, target)
}

/// [`extrema`] for any orderable element type. `values` is the list's values sliced to
/// start at offset `base`.
fn generic_extrema<O: OffsetSizeTrait>(
    list: &GenericListArray<O>,
    values: &ArrayRef,
    base: usize,
    target: Ordering,
) -> Result<ArrayRef> {
    let offsets = list.offsets();
    // Compare canonicalized floats, so that NaN is the greatest value and -0.0 equals 0.0 at
    // any depth, but return the original element.
    let normalized = normalize_array(values)?;
    // Spark orders NULLs nested inside arrays and structs before other values.
    let cmp = make_comparator(
        normalized.as_ref(),
        normalized.as_ref(),
        SortOptions::default(),
    )?;

    let indices: UInt64Array = offsets
        .windows(2)
        .enumerate()
        .map(|(row, w)| {
            if list.is_null(row) {
                return None;
            }
            let (start, end) = (w[0].as_usize() - base, w[1].as_usize() - base);
            (start..end)
                .filter(|&i| values.is_valid(i))
                .reduce(|best, i| if cmp(i, best) == target { i } else { best })
                .map(|i| i as u64)
        })
        .collect();

    Ok(take(values.as_ref(), &indices, None)?)
}

/// Spark's float ordering: NaN is equal to NaN and greater than every other value, and
/// -0.0 is equal to 0.0 (as under `partial_cmp`).
pub(super) fn spark_float_cmp<F: PartialOrd>(a: F, b: F) -> Ordering {
    // `partial_cmp` fails only when a NaN is involved; `x != x` holds only for NaN.
    #[expect(clippy::eq_op)]
    a.partial_cmp(&b).unwrap_or_else(|| (a != a).cmp(&(b != b)))
}

/// [`extrema`] for primitive elements. `values` is the list's values sliced to start at
/// offset `base`. The winning value is copied unchanged, so the sign of a zero and the bits
/// of a NaN are kept, and the result keeps the element type's precision, scale or time zone.
fn primitive_extrema<T, O>(
    list: &GenericListArray<O>,
    values: &PrimitiveArray<T>,
    base: usize,
    target: Ordering,
    cmp: impl Fn(T::Native, T::Native) -> Ordering,
) -> PrimitiveArray<T>
where
    T: ArrowPrimitiveType,
    O: OffsetSizeTrait,
{
    let raw = values.values();
    let result: PrimitiveArray<T> = list
        .offsets()
        .windows(2)
        .enumerate()
        .map(|(row, w)| {
            if list.is_null(row) {
                return None;
            }
            let (start, end) = (w[0].as_usize() - base, w[1].as_usize() - base);
            let mut best: Option<T::Native> = None;
            for i in start..end {
                if values.is_null(i) {
                    continue;
                }
                let v = raw[i];
                best = match best {
                    Some(b) if cmp(v, b) != target => Some(b),
                    _ => Some(v),
                };
            }
            best
        })
        .collect();
    result.with_data_type(values.data_type().clone())
}
