// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Float normalization shared by the functions that compare values.
//!
//! Spark compares floating point values with `-0.0 == 0.0` and `NaN == NaN`, while arrow
//! compares them by their bits or by the IEEE total order. Rewriting `-0.0` to `0.0` and
//! every NaN to the canonical NaN, at any depth of nested types, makes those comparisons
//! follow Spark's float equality.

use arrow::array::{
    Array, ArrayRef, AsArray, FixedSizeListArray, GenericListArray, MapArray,
    OffsetSizeTrait, StructArray,
};
use arrow::datatypes::{DataType, FieldRef, Float32Type, Float64Type};
use datafusion_common::{Result, ScalarValue};
use datafusion_expr::ColumnarValue;
use std::sync::Arc;

/// Normalizes the floats in a [`ColumnarValue`], see [`normalize_array`].
pub(crate) fn normalize_floats(value: &ColumnarValue) -> Result<ColumnarValue> {
    if !contains_float(&value.data_type()) {
        return Ok(value.clone());
    }
    match value {
        ColumnarValue::Array(array) => Ok(ColumnarValue::Array(normalize_array(array)?)),
        ColumnarValue::Scalar(scalar) => {
            let array = normalize_array(&scalar.to_array()?)?;
            Ok(ColumnarValue::Scalar(ScalarValue::try_from_array(
                &array, 0,
            )?))
        }
    }
}

/// Returns whether values of this type are, or hold at any depth, floating point numbers.
pub(crate) fn contains_float(data_type: &DataType) -> bool {
    match data_type {
        DataType::Float32 | DataType::Float64 => true,
        DataType::List(field)
        | DataType::LargeList(field)
        | DataType::FixedSizeList(field, _)
        | DataType::Map(field, _) => contains_float(field.data_type()),
        DataType::Struct(fields) => {
            fields.iter().any(|field| contains_float(field.data_type()))
        }
        _ => false,
    }
}

/// Rewrites `-0.0` to `0.0` and every NaN to the canonical NaN at any depth of list, large
/// list, fixed-size list, struct and map. Children without floats are reused as they are.
pub(crate) fn normalize_array(array: &ArrayRef) -> Result<ArrayRef> {
    if !contains_float(array.data_type()) {
        return Ok(Arc::clone(array));
    }
    Ok(match array.data_type() {
        DataType::Float32 => Arc::new(
            array
                .as_primitive::<Float32Type>()
                .unary::<_, Float32Type>(|v| {
                    if v.is_nan() {
                        f32::NAN
                    } else if v == 0.0 {
                        0.0
                    } else {
                        v
                    }
                }),
        ),
        DataType::Float64 => Arc::new(
            array
                .as_primitive::<Float64Type>()
                .unary::<_, Float64Type>(|v| {
                    if v.is_nan() {
                        f64::NAN
                    } else if v == 0.0 {
                        0.0
                    } else {
                        v
                    }
                }),
        ),
        DataType::List(field) => normalize_list(array.as_list::<i32>(), field)?,
        DataType::LargeList(field) => normalize_list(array.as_list::<i64>(), field)?,
        DataType::FixedSizeList(field, size) => {
            let list = array.as_fixed_size_list();
            // The length is passed explicitly: a zero-width list has no values to infer it from.
            Arc::new(FixedSizeListArray::try_new_with_length(
                Arc::clone(field),
                *size,
                normalize_array(list.values())?,
                list.nulls().cloned(),
                list.len(),
            )?)
        }
        DataType::Struct(fields) => {
            let columns = array
                .as_struct()
                .columns()
                .iter()
                .map(normalize_array)
                .collect::<Result<Vec<_>>>()?;
            Arc::new(StructArray::try_new(
                fields.clone(),
                columns,
                array.nulls().cloned(),
            )?)
        }
        DataType::Map(field, ordered) => {
            let map = array.as_map();
            let entries: ArrayRef = Arc::new(map.entries().clone());
            let entries = normalize_array(&entries)?;
            Arc::new(MapArray::try_new(
                Arc::clone(field),
                map.offsets().clone(),
                entries.as_struct().clone(),
                map.nulls().cloned(),
                *ordered,
            )?)
        }
        _ => Arc::clone(array),
    })
}

fn normalize_list<O: OffsetSizeTrait>(
    list: &GenericListArray<O>,
    field: &FieldRef,
) -> Result<ArrayRef> {
    Ok(Arc::new(GenericListArray::<O>::try_new(
        Arc::clone(field),
        list.offsets().clone(),
        normalize_array(list.values())?,
        list.nulls().cloned(),
    )?))
}
