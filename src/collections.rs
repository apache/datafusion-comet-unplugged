// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Spark's functions of arrays and maps that neither datafusion-spark nor DataFusion has.

use std::sync::Arc;

use datafusion::arrow::array::{
    new_empty_array, new_null_array, Array, ArrayRef, AsArray, Int32Array, UInt32Array,
};
use datafusion::arrow::buffer::NullBuffer;
use datafusion::arrow::compute::{concat, take};
use datafusion::arrow::datatypes::{DataType, Field, FieldRef};
use datafusion::common::{plan_err, DFSchema, Result, ScalarValue};
use datafusion::functions_nested::expr_fn::{array_concat, map_keys};
use datafusion::logical_expr::binary::comparison_coercion;
use datafusion::logical_expr::planner::PlannerResult;
use datafusion::logical_expr::{
    lit, when, ColumnarValue, Expr, ExprSchemable, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDF,
    ScalarUDFImpl, Signature, Volatility,
};

use crate::expand::cast_to;
use crate::lambda::{check_keys, entry_fields, list, map, map_type, Elements};
use crate::udf::{function, Arg, Call};

pub fn collection_functions() -> Vec<Arc<ScalarUDF>> {
    vec![
        function("array_size", &[Arg::Any], 0, array_size_type, array_size),
        function("size", &[Arg::Any], 0, size_type, size),
        function("cardinality", &[Arg::Any], 0, size_type, size),
        array_append(),
        array_prepend(),
        Arc::new(ScalarUDF::new_from_impl(SparkArray {
            inner: datafusion_spark::function::array::array(),
        })),
        Arc::new(ScalarUDF::new_from_impl(MapConcat {
            signature: Signature::user_defined(Volatility::Immutable),
        })),
    ]
}

fn array_size_type(args: &[DataType]) -> Result<DataType> {
    match &args[0] {
        DataType::List(_) | DataType::Null => Ok(DataType::Int32),
        other => plan_err!(
            "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] array_size takes an array, not {other}. \
             SQLSTATE: 42K09"
        ),
    }
}

fn array_size(call: &Call) -> Result<ArrayRef> {
    let DataType::List(_) = call.args[0].data_type() else {
        return Ok(new_null_array(&DataType::Int32, call.rows));
    };
    let arrays = call.args[0].as_list::<i32>();
    let sizes = arrays.offsets().lengths().map(|n| n as i32);
    Ok(Arc::new(Int32Array::new(
        sizes.collect(),
        arrays.nulls().cloned(),
    )))
}

fn size_type(args: &[DataType]) -> Result<DataType> {
    match &args[0] {
        DataType::List(_) | DataType::Map(..) | DataType::Null => Ok(DataType::Int32),
        other => plan_err!(
            "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] size takes an array or a map, not {other}. \
             SQLSTATE: 42K09"
        ),
    }
}

/// The number of items or entries, which for NULL is NULL in ANSI mode, and -1 without it.
fn size(call: &Call) -> Result<ArrayRef> {
    let collection = &call.args[0];
    let of_null = (!call.ansi).then_some(-1);
    let offsets = match collection.data_type() {
        DataType::List(_) => collection.as_list::<i32>().offsets(),
        DataType::Map(..) => collection.as_map().offsets(),
        _ => return Ok(Arc::new(Int32Array::from(vec![of_null; call.rows]))),
    };
    let sizes = offsets.lengths().enumerate();
    let sizes = sizes.map(|(row, n)| match collection.is_null(row) {
        true => of_null,
        false => Some(n as i32),
    });
    Ok(Arc::new(sizes.collect::<Int32Array>()))
}

/// `array` and `item`, with the items of both cast to the wider of their types.
pub fn with_common_item(
    name: &str,
    array: Expr,
    item: Expr,
    schema: &DFSchema,
) -> Result<(Expr, Expr)> {
    let (array_type, given) = (array.get_type(schema)?, item.get_type(schema)?);
    let DataType::List(field) = &array_type else {
        return plan_err!(
            "[DATATYPE_MISMATCH.ARRAY_FUNCTION_DIFF_TYPES] {name} takes an array, not \
             {array_type}. SQLSTATE: 42K09"
        );
    };
    let common = if field.data_type() == &given || given.is_null() {
        Some(field.data_type().clone())
    } else if field.data_type().is_null() {
        Some(given.clone())
    } else {
        comparison_coercion(field.data_type(), &given)
    };
    let Some(common) = common else {
        return plan_err!(
            "[DATATYPE_MISMATCH.ARRAY_FUNCTION_DIFF_TYPES] {name} cannot combine an array of {} \
             with {given}. SQLSTATE: 42K09",
            field.data_type()
        );
    };
    let list = DataType::List(Arc::new(Field::new_list_field(common.clone(), true)));
    Ok((
        cast_to(array, &list, schema)?,
        cast_to(item, &common, schema)?,
    ))
}

pub fn array_append() -> Arc<ScalarUDF> {
    let returns = |args: &[DataType]| Ok(args[0].clone());
    function("array_append", &[Arg::Any; 2], 0, returns, |call| {
        with_item(call, true)
    })
}

pub fn array_prepend() -> Arc<ScalarUDF> {
    let returns = |args: &[DataType]| Ok(args[0].clone());
    function("array_prepend", &[Arg::Any; 2], 0, returns, |call| {
        with_item(call, false)
    })
}

/// The arrays of the first argument with the items of the second as their first or `last` ones.
fn with_item(call: &Call, last: bool) -> Result<ArrayRef> {
    let arrays = Elements::new(&call.args[0])?;
    let items = &call.args[1];
    let both = concat(&[arrays.values.as_ref(), items.as_ref()])?;
    let mut indices = vec![];
    let mut lengths = vec![];
    for (row, (start, n)) in arrays.starts().into_iter().zip(&arrays.lengths).enumerate() {
        if call.args[0].is_null(row) {
            lengths.push(0);
            continue;
        }
        let item = (arrays.values.len() + row) as u32;
        indices.extend((!last).then_some(item));
        indices.extend(start as u32..(start + n) as u32);
        indices.extend(last.then_some(item));
        lengths.push(n + 1);
    }
    let values = take(&both, &UInt32Array::from(indices), None)?;
    let nulls = call.args[0].nulls().cloned();
    list(call.return_type, &lengths, values, nulls)
}

pub fn map_contains_key(map: Expr, key: Expr, schema: &DFSchema) -> Result<Expr> {
    let (map_type, given) = (map.get_type(schema)?, key.get_type(schema)?);
    let keys = entry_fields(&map_type)?.0;
    if given.is_null() {
        return plan_err!(
            "[DATATYPE_MISMATCH.NULL_TYPE] Cannot resolve `map_contains_key` due to data type \
             mismatch: Null typed values cannot be used as arguments. SQLSTATE: 42K09"
        );
    }
    let Some(common) = comparison_coercion(keys.data_type(), &given) else {
        return plan_err!(
            "[DATATYPE_MISMATCH.MAP_FUNCTION_DIFF_TYPES] map_contains_key cannot look for {given} \
             in a map with keys of {}. SQLSTATE: 42K09",
            keys.data_type()
        );
    };
    let list = DataType::List(Arc::new(Field::new_list_field(common.clone(), true)));
    let keys = cast_to(map_keys(map), &list, schema)?;
    let key = cast_to(key, &common, schema)?;
    // An executor has this function, and not the one of DataFusion that it replaces.
    Ok(datafusion_spark::function::array::spark_array_contains().call(vec![keys, key]))
}

/// `concat` of arrays, which is NULL if one of them is. Gives back the arguments if none is an array.
pub fn concat_arrays(args: Vec<Expr>, schema: &DFSchema) -> Result<PlannerResult<Vec<Expr>>> {
    let types: Result<Vec<_>> = args.iter().map(|a| a.get_type(schema)).collect();
    let types = types?;
    if !types.iter().any(|t| matches!(t, DataType::List(_))) {
        return Ok(PlannerResult::Original(args));
    }
    let mut common: Option<DataType> = None;
    for t in &types {
        let item = match t {
            DataType::List(item) => item.data_type(),
            _ => return different_types(&types),
        };
        common = match common {
            Some(c) if c == *item || item.is_null() => Some(c),
            Some(c) if !c.is_null() && c.is_string() != item.is_string() => {
                return different_types(&types)
            }
            Some(c) if !c.is_null() => match comparison_coercion(&c, item) {
                Some(c) => Some(c),
                None => return different_types(&types),
            },
            _ => Some(item.clone()),
        };
    }
    let common = common.unwrap_or(DataType::Null);
    let list = DataType::List(Arc::new(Field::new_list_field(common, true)));
    let mut missing: Option<Expr> = None;
    let mut arrays = vec![];
    for arg in args {
        if arg.nullable(schema)? {
            let is_null = arg.clone().is_null();
            missing = Some(match missing {
                Some(m) => m.or(is_null),
                None => is_null,
            });
        }
        arrays.push(cast_to(arg, &list, schema)?);
    }
    let all = match arrays.len() {
        1 => arrays.remove(0),
        _ => array_concat(arrays),
    };
    Ok(PlannerResult::Planned(match missing {
        Some(missing) => when(missing, lit(ScalarValue::try_from(&list)?)).otherwise(all)?,
        None => all,
    }))
}

fn different_types<T>(types: &[DataType]) -> Result<T> {
    let types: Vec<_> = types.iter().map(|t| t.to_string()).collect();
    plan_err!(
        "[DATATYPE_MISMATCH.DATA_DIFF_TYPES] The arguments of concat should all have the same type, \
         not {}. SQLSTATE: 42K09",
        types.join(", ")
    )
}

/// `map_concat(map, ..)`, in which a key that two maps have is an error.
#[derive(Debug, PartialEq, Eq, Hash)]
struct MapConcat {
    signature: Signature,
}

impl ScalarUDFImpl for MapConcat {
    fn name(&self) -> &str {
        "map_concat"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        let mut common: Option<(DataType, DataType)> = None;
        for t in arg_types {
            let (key, value) = entry_fields(t)?;
            let (key, value) = (key.data_type().clone(), value.data_type().clone());
            common = Some(match common {
                None => (key, value),
                Some((k, v)) => {
                    let wider = |a: &DataType, b: &DataType| {
                        if a == b || b.is_null() {
                            Some(a.clone())
                        } else if a.is_null() {
                            Some(b.clone())
                        } else {
                            comparison_coercion(a, b)
                        }
                    };
                    match (wider(&k, &key), wider(&v, &value)) {
                        (Some(k), Some(v)) => (k, v),
                        _ => {
                            return plan_err!(
                                "[DATATYPE_MISMATCH.DATA_DIFF_TYPES] The maps of map_concat have \
                                 different types. SQLSTATE: 42K09"
                            )
                        }
                    }
                }
            });
        }
        Ok(match common {
            Some((key, value)) => vec![map_type(&key, &value); arg_types.len()],
            None => vec![],
        })
    }

    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType> {
        Ok(match arg_types.first() {
            Some(t) => t.clone(),
            None => map_type(&DataType::Utf8, &DataType::Utf8),
        })
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let to = args.return_field.data_type();
        let maps = args.args.iter().map(|a| a.to_array(args.number_rows));
        let maps = maps.collect::<Result<Vec<_>>>()?;
        if maps.is_empty() {
            let (key, value) = entry_fields(to)?;
            let (key, value) = (
                new_empty_array(key.data_type()),
                new_empty_array(value.data_type()),
            );
            return Ok(ColumnarValue::Array(map(
                to,
                &vec![0; args.number_rows],
                key,
                value,
                None,
            )?));
        }
        let nulls = maps.iter().fold(None, |n: Option<NullBuffer>, m| {
            NullBuffer::union(n.as_ref(), m.nulls())
        });
        let maps = maps.iter().map(Elements::new).collect::<Result<Vec<_>>>()?;
        let starts: Vec<_> = maps.iter().map(|m| m.starts()).collect();
        let values: Vec<&dyn Array> = maps.iter().map(|m| m.values.as_ref()).collect();
        let entries = concat(&values)?;
        let mut indices = vec![];
        let mut lengths = vec![];
        for row in 0..args.number_rows {
            let before = indices.len();
            let mut offset = 0;
            for (map, starts) in maps.iter().zip(&starts) {
                if nulls.as_ref().is_none_or(|n| n.is_valid(row)) {
                    let start = (offset + starts[row]) as u32;
                    indices.extend(start..start + map.lengths[row] as u32);
                }
                offset += map.values.len();
            }
            lengths.push(indices.len() - before);
        }
        let entries = take(&entries, &UInt32Array::from(indices), None)?;
        let entries = entries.as_struct();
        check_keys(entries.column(0), &lengths)?;
        let (keys, values) = (Arc::clone(entries.column(0)), Arc::clone(entries.column(1)));
        Ok(ColumnarValue::Array(map(
            to, &lengths, keys, values, nulls,
        )?))
    }
}

/// datafusion-spark's `array`, which cannot find the common type of some of Spark's types, such as
/// a binary and a NULL.
#[derive(Debug, PartialEq, Eq, Hash)]
struct SparkArray {
    inner: Arc<ScalarUDF>,
}

impl ScalarUDFImpl for SparkArray {
    fn name(&self) -> &str {
        "array"
    }

    fn signature(&self) -> &Signature {
        self.inner.signature()
    }

    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        let mut given = arg_types.iter().filter(|t| !t.is_null());
        let Some(first) = given.next() else {
            return Ok(arg_types.to_vec());
        };
        let common = given.try_fold(first.clone(), |common, t| match (&common, t) {
            (a, b) if a == b => Some(common),
            (DataType::Date32, DataType::Timestamp(..)) => Some(t.clone()),
            (DataType::Timestamp(..), DataType::Date32) => Some(common),
            _ => None,
        });
        match common {
            Some(common) => Ok(vec![common; arg_types.len()]),
            None => self.inner.coerce_types(arg_types),
        }
    }

    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType> {
        self.inner.return_type(arg_types)
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        self.inner.return_field_from_args(args)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        self.inner.invoke_with_args(args)
    }
}
