// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Spark's functions that take lambda functions, except `filter`, which is in `crates/functions`.
//!
//! A lambda function is evaluated on a batch that holds the elements of all the rows, and not on one
//! element at a time. `aggregate` is the exception: the result of an element is an input of the next,
//! so it evaluates one batch for each position in the arrays.

use std::cmp::Ordering;
use std::collections::{HashMap, HashSet};
use std::fmt::Debug;
use std::sync::Arc;

use comet_unplugged_functions::function::array::sort_array::SparkSortArray;
use datafusion::arrow::array::{
    new_empty_array, new_null_array, Array, ArrayRef, AsArray, BooleanArray, BooleanBuilder,
    Int32Array, ListArray, MapArray, StructArray, UInt32Array,
};
use datafusion::arrow::buffer::{NullBuffer, OffsetBuffer};
use datafusion::arrow::compute::{cast, concat, filter, interleave, take, take_arrays};
use datafusion::arrow::datatypes::{DataType, Field, FieldRef, Fields, Int32Type};
use datafusion::arrow::row::{RowConverter, SortField};
use datafusion::common::{exec_err, internal_err, plan_err, Result};
use datafusion::logical_expr::binary::comparison_coercion;
use datafusion::logical_expr::{
    ColumnarValue, HigherOrderFunctionArgs, HigherOrderReturnFieldArgs, HigherOrderSignature,
    HigherOrderUDF, HigherOrderUDFImpl, LambdaArgument, LambdaParametersProgress,
    ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, ValueOrLambda, Volatility,
};

/// The functions of this module.
pub fn lambda_functions() -> Vec<Arc<HigherOrderUDF>> {
    use Kind::*;
    [
        ("transform", Transform),
        ("exists", Exists),
        ("forall", Forall),
        ("aggregate", Aggregate),
        ("reduce", Aggregate),
        ("zip_with", ZipWith),
        ("transform_keys", TransformKeys),
        ("transform_values", TransformValues),
        ("map_filter", MapFilter),
        ("map_zip_with", MapZipWith),
        ("array_sort", ArraySort),
    ]
    .into_iter()
    .map(|(name, kind)| {
        Arc::new(HigherOrderUDF::new_from_impl(LambdaFunction::new(
            name, kind,
        )))
    })
    .collect()
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum Kind {
    Transform,
    Exists,
    Forall,
    /// `aggregate(array, start, merge[, finish])`
    Aggregate,
    ZipWith,
    TransformKeys,
    TransformValues,
    MapFilter,
    MapZipWith,
    /// `array_sort(array, comparator)`. Without a comparator it is a scalar function.
    ArraySort,
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct LambdaFunction {
    name: &'static str,
    kind: Kind,
    signature: HigherOrderSignature,
}

impl LambdaFunction {
    fn new(name: &'static str, kind: Kind) -> Self {
        let (value, lambda) = (ValueOrLambda::Value(()), ValueOrLambda::Lambda(()));
        let volatility = Volatility::Immutable;
        let signature = match kind {
            Kind::Aggregate => HigherOrderSignature::user_defined(volatility),
            Kind::ZipWith | Kind::MapZipWith => {
                HigherOrderSignature::exact(vec![value.clone(), value, lambda], volatility)
            }
            _ => HigherOrderSignature::exact(vec![value, lambda], volatility),
        };
        Self {
            name,
            kind,
            signature,
        }
    }

    fn takes_maps(&self) -> bool {
        use Kind::*;
        matches!(
            self.kind,
            TransformKeys | TransformValues | MapFilter | MapZipWith
        )
    }

    /// The parameters of each lambda function, from the fields of the arguments.
    fn parameters<L: Debug>(
        &self,
        args: &[ValueOrLambda<FieldRef, L>],
    ) -> Result<Vec<Vec<FieldRef>>> {
        let values: Vec<&FieldRef> = args
            .iter()
            .filter_map(|a| match a {
                ValueOrLambda::Value(f) => Some(f),
                ValueOrLambda::Lambda(_) => None,
            })
            .collect();
        let nullable = |f: &FieldRef| Arc::new(f.as_ref().clone().with_nullable(true));
        let element = |i: usize| match values[i].data_type() {
            DataType::List(e) => Ok(Arc::clone(e)),
            other => internal_err!("{} expects a coerced array, got {other}", self.name),
        };
        let entry = |i: usize| entry_fields(values[i].data_type());
        Ok(match self.kind {
            Kind::Transform => vec![vec![
                element(0)?,
                Arc::new(Field::new("index", DataType::Int32, false)),
            ]],
            Kind::Exists | Kind::Forall => vec![vec![element(0)?]],
            Kind::ArraySort => vec![vec![element(0)?, element(0)?]],
            Kind::Aggregate => match args {
                [ValueOrLambda::Value(_), ValueOrLambda::Value(start), ValueOrLambda::Lambda(_)] => {
                    vec![vec![nullable(start), element(0)?]]
                }
                [ValueOrLambda::Value(_), ValueOrLambda::Value(start), ValueOrLambda::Lambda(_), ValueOrLambda::Lambda(_)] =>
                {
                    vec![vec![nullable(start), element(0)?], vec![nullable(start)]]
                }
                _ => {
                    return plan_err!(
                        "{} takes an array, a start value, a lambda function to merge with, and \
                         optionally one for the result",
                        self.name
                    )
                }
            },
            Kind::ZipWith => vec![vec![nullable(&element(0)?), nullable(&element(1)?)]],
            Kind::TransformKeys | Kind::TransformValues | Kind::MapFilter => {
                let (key, value) = entry(0)?;
                vec![vec![key, value]]
            }
            Kind::MapZipWith => {
                let ((key, left), (_, right)) = (entry(0)?, entry(1)?);
                vec![vec![key, nullable(&left), nullable(&right)]]
            }
        })
    }

    fn return_type(&self, args: &[ValueOrLambda<FieldRef, FieldRef>]) -> Result<DataType> {
        let (ValueOrLambda::Value(first) | ValueOrLambda::Lambda(first)) = &args[0];
        let Some(ValueOrLambda::Lambda(result)) = args.last() else {
            return plan_err!("{} takes a lambda function as its last argument", self.name);
        };
        let check_boolean = || match result.data_type() {
            DataType::Boolean | DataType::Null => Ok(()),
            other => plan_err!(
                "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] The lambda function of `{}` requires \
                 the \"BOOLEAN\" type, however it has the type {other}. SQLSTATE: 42K09",
                self.name
            ),
        };
        let list = || DataType::new_list(result.data_type().clone(), true);
        Ok(match self.kind {
            Kind::Transform | Kind::ZipWith => list(),
            Kind::Exists | Kind::Forall => {
                check_boolean()?;
                DataType::Boolean
            }
            Kind::MapFilter => {
                check_boolean()?;
                first.data_type().clone()
            }
            Kind::ArraySort => {
                if !result.data_type().is_integer() {
                    return plan_err!(
                        "[DATATYPE_MISMATCH.UNEXPECTED_RETURN_TYPE] The comparator of `array_sort` \
                         requires the return type \"INT\", but it returns {}. SQLSTATE: 42K09",
                        result.data_type()
                    );
                }
                first.data_type().clone()
            }
            Kind::Aggregate => {
                if let [_, ValueOrLambda::Value(start), ValueOrLambda::Lambda(merge), ..] = args {
                    if !same_type(start.data_type(), merge.data_type()) {
                        return plan_err!(
                            "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] The merge function of `{}` \
                             returns {}, but the start value has the type {}. SQLSTATE: 42K09",
                            self.name,
                            merge.data_type(),
                            start.data_type()
                        );
                    }
                    if args.len() == 3 {
                        return Ok(start.data_type().clone());
                    }
                }
                result.data_type().clone()
            }
            Kind::TransformKeys => {
                let (_, value) = entry_fields(first.data_type())?;
                map_type(result.data_type(), value.data_type())
            }
            Kind::TransformValues | Kind::MapZipWith => {
                let (key, _) = entry_fields(first.data_type())?;
                map_type(key.data_type(), result.data_type())
            }
        })
    }
}

impl HigherOrderUDFImpl for LambdaFunction {
    fn name(&self) -> &str {
        self.name
    }

    fn signature(&self) -> &HigherOrderSignature {
        &self.signature
    }

    fn coerce_value_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        // The start value of `aggregate` can have any type.
        let collections = match self.kind {
            Kind::Aggregate if arg_types.len() != 2 => {
                return plan_err!("{} takes an array and a start value", self.name)
            }
            Kind::Aggregate => 1,
            _ => arg_types.len(),
        };
        let mut types: Vec<DataType> = arg_types
            .iter()
            .enumerate()
            .map(|(i, t)| match t {
                t if i >= collections => Ok(t.clone()),
                DataType::Map(..) if self.takes_maps() => Ok(t.clone()),
                DataType::List(e)
                | DataType::LargeList(e)
                | DataType::FixedSizeList(e, _)
                | DataType::ListView(e)
                | DataType::LargeListView(e)
                    if !self.takes_maps() =>
                {
                    Ok(DataType::List(Arc::clone(e)))
                }
                other => plan_err!(
                    "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] Parameter {} of `{}` requires the \
                     \"{}\" type, however it has the type {other}. SQLSTATE: 42K09",
                    i + 1,
                    self.name,
                    if self.takes_maps() { "MAP" } else { "ARRAY" }
                ),
            })
            .collect::<Result<_>>()?;
        if let (Kind::MapZipWith, [left, right]) = (self.kind, types.as_mut_slice()) {
            let ((l, left_value), (r, right_value)) = (entry_fields(left)?, entry_fields(right)?);
            if !same_type(l.data_type(), r.data_type()) {
                let Some(key) = comparison_coercion(l.data_type(), r.data_type()) else {
                    return plan_err!(
                        "[DATATYPE_MISMATCH.MAP_ZIP_WITH_DIFF_TYPES] The maps of `map_zip_with` \
                         have keys of the types {} and {}. SQLSTATE: 42K09",
                        l.data_type(),
                        r.data_type()
                    );
                };
                *left = map_type(&key, left_value.data_type());
                *right = map_type(&key, right_value.data_type());
            }
        }
        Ok(types)
    }

    fn lambda_parameters(
        &self,
        _step: usize,
        fields: &[ValueOrLambda<FieldRef, Option<FieldRef>>],
    ) -> Result<LambdaParametersProgress> {
        Ok(LambdaParametersProgress::Complete(self.parameters(fields)?))
    }

    fn return_field_from_args(&self, args: HigherOrderReturnFieldArgs) -> Result<FieldRef> {
        let data_type = self.return_type(args.arg_fields)?;
        Ok(Arc::new(Field::new(self.name, data_type, true)))
    }

    fn invoke_with_args(&self, args: HigherOrderFunctionArgs) -> Result<ColumnarValue> {
        let mut values = vec![];
        let mut lambdas = vec![];
        for (arg, field) in args.args.iter().zip(&args.arg_fields) {
            match (arg, field) {
                (ValueOrLambda::Value(v), _) => values.push(v.to_array(args.number_rows)?),
                (ValueOrLambda::Lambda(l), ValueOrLambda::Lambda(f)) => lambdas.push(Body {
                    lambda: l,
                    data_type: f.data_type().clone(),
                }),
                _ => return internal_err!("{} got mismatched arguments", self.name),
            }
        }
        let body = &lambdas[0];
        let return_type = args.return_field.data_type();
        let result = match self.kind {
            Kind::Transform => {
                let list = Elements::new(&values[0])?;
                let positions = list.positions();
                let result = body.evaluate(&[&list.values, &positions], &list.rows)?;
                list.list_of(return_type, result)?
            }
            Kind::Exists => any(&values[0], body, true)?,
            Kind::Forall => any(&values[0], body, false)?,
            Kind::Aggregate => {
                aggregate(&values[0], &values[1], body, lambdas.get(1), return_type)?
            }
            Kind::ZipWith => zip_with(&values[0], &values[1], body, return_type)?,
            Kind::TransformKeys => {
                let map = Elements::new(&values[0])?;
                let (keys, values) = (map.column(0), map.column(1));
                let keys = body.evaluate(&[&keys, &values], &map.rows)?;
                check_keys(&keys, &map.lengths)?;
                map.map_of(return_type, keys, values)?
            }
            Kind::TransformValues => {
                let map = Elements::new(&values[0])?;
                let (keys, values) = (map.column(0), map.column(1));
                let values = body.evaluate(&[&keys, &values], &map.rows)?;
                map.map_of(return_type, keys, values)?
            }
            Kind::MapFilter => map_filter(&values[0], body, return_type)?,
            Kind::MapZipWith => map_zip_with(&values[0], &values[1], body, return_type)?,
            Kind::ArraySort => sort_with(&values[0], body, return_type)?,
        };
        Ok(ColumnarValue::Array(result))
    }
}

/// Whether two types are the same without the names and nullability of nested fields.
pub(crate) fn same_type(a: &DataType, b: &DataType) -> bool {
    a.equals_datatype(b) || (a.is_string() && b.is_string()) || a.is_null() || b.is_null()
}

pub(crate) fn entry_fields(map: &DataType) -> Result<(FieldRef, FieldRef)> {
    if let DataType::Map(entries, _) = map {
        if let DataType::Struct(fields) = entries.data_type() {
            return Ok((Arc::clone(&fields[0]), Arc::clone(&fields[1])));
        }
    }
    internal_err!("expected a map, got {map}")
}

pub(crate) fn map_type(key: &DataType, value: &DataType) -> DataType {
    let fields = Fields::from(vec![
        Field::new("key", key.clone(), false),
        Field::new("value", value.clone(), true),
    ]);
    let entries = Field::new("entries", DataType::Struct(fields), false);
    DataType::Map(Arc::new(entries), false)
}

/// A lambda function, with the type of its result.
struct Body<'a> {
    lambda: &'a LambdaArgument,
    data_type: DataType,
}

impl Body<'_> {
    /// Evaluates the function on `params`, where element `i` belongs to row `rows[i]`.
    fn evaluate(&self, params: &[&ArrayRef], rows: &UInt32Array) -> Result<ArrayRef> {
        if rows.is_empty() {
            return Ok(new_empty_array(&self.data_type));
        }
        let params: Vec<_> = params.iter().map(|p| || Ok(Arc::clone(*p))).collect();
        let params: Vec<&dyn Fn() -> Result<ArrayRef>> =
            params.iter().map(|p| p as &dyn Fn() -> _).collect();
        self.lambda
            .evaluate(&params, |captures| Ok(take_arrays(captures, rows, None)?))?
            .into_array(rows.len())
    }

    /// [`Self::evaluate`], for a predicate.
    fn matches(&self, params: &[&ArrayRef], rows: &UInt32Array) -> Result<BooleanArray> {
        let result = cast(&self.evaluate(params, rows)?, &DataType::Boolean)?;
        Ok(result.as_boolean().clone())
    }
}

/// The elements of all the rows of an array or map column, without any under NULL rows.
pub(crate) struct Elements {
    /// The elements of arrays, or the entries of maps as structs.
    pub values: ArrayRef,
    /// How many elements each row has.
    pub lengths: Vec<usize>,
    /// The row of each element.
    rows: UInt32Array,
    nulls: Option<NullBuffer>,
}

impl Elements {
    pub fn new(array: &ArrayRef) -> Result<Self> {
        let (offsets, values): (&OffsetBuffer<i32>, ArrayRef) = match array.data_type() {
            DataType::List(_) => {
                let list = array.as_list::<i32>();
                (list.offsets(), Arc::clone(list.values()))
            }
            DataType::Map(..) => {
                let map = array.as_map();
                (map.offsets(), Arc::new(map.entries().clone()))
            }
            other => return internal_err!("expected an array or a map, got {other}"),
        };
        let mut lengths = Vec::with_capacity(array.len());
        let mut rows = vec![];
        let mut indices = vec![];
        for (row, w) in offsets.windows(2).enumerate() {
            let range = if array.is_null(row) {
                0..0
            } else {
                w[0] as u32..w[1] as u32
            };
            lengths.push(range.len());
            rows.resize(rows.len() + range.len(), row as u32);
            indices.extend(range);
        }
        // Most of the time the elements are contiguous, and need no copy.
        let (first, last) = (offsets[0] as usize, offsets[array.len()] as usize);
        let values = if last - first == indices.len() {
            values.slice(first, indices.len())
        } else {
            take(&values, &UInt32Array::from(indices), None)?
        };
        Ok(Self {
            values,
            lengths,
            rows: rows.into(),
            nulls: array.nulls().cloned(),
        })
    }

    /// The position of each element in its row.
    fn positions(&self) -> ArrayRef {
        let positions = self.lengths.iter().flat_map(|&n| 0..n as i32);
        Arc::new(Int32Array::from_iter_values(positions))
    }

    /// The keys or values of a map's entries.
    fn column(&self, i: usize) -> ArrayRef {
        Arc::clone(self.values.as_struct().column(i))
    }

    /// The index of the first element of each row.
    pub fn starts(&self) -> Vec<usize> {
        let mut next = 0;
        self.lengths
            .iter()
            .map(|n| {
                next += n;
                next - n
            })
            .collect()
    }

    /// Arrays with other elements, in the same number for each row.
    fn list_of(&self, data_type: &DataType, values: ArrayRef) -> Result<ArrayRef> {
        list(data_type, &self.lengths, values, self.nulls.clone())
    }

    fn map_of(&self, data_type: &DataType, keys: ArrayRef, values: ArrayRef) -> Result<ArrayRef> {
        map(data_type, &self.lengths, keys, values, self.nulls.clone())
    }
}

pub(crate) fn list(
    data_type: &DataType,
    lengths: &[usize],
    values: ArrayRef,
    nulls: Option<NullBuffer>,
) -> Result<ArrayRef> {
    let DataType::List(field) = data_type else {
        return internal_err!("expected an array type, got {data_type}");
    };
    let offsets = OffsetBuffer::from_lengths(lengths.iter().copied());
    let values = cast(&values, field.data_type())?;
    Ok(Arc::new(ListArray::try_new(
        Arc::clone(field),
        offsets,
        values,
        nulls,
    )?))
}

pub(crate) fn map(
    data_type: &DataType,
    lengths: &[usize],
    keys: ArrayRef,
    values: ArrayRef,
    nulls: Option<NullBuffer>,
) -> Result<ArrayRef> {
    let DataType::Map(entries, sorted) = data_type else {
        return internal_err!("expected a map type, got {data_type}");
    };
    let DataType::Struct(fields) = entries.data_type() else {
        return internal_err!("expected map entries, got {entries}");
    };
    let columns = vec![
        cast(&keys, fields[0].data_type())?,
        cast(&values, fields[1].data_type())?,
    ];
    Ok(Arc::new(MapArray::try_new(
        Arc::clone(entries),
        OffsetBuffer::from_lengths(lengths.iter().copied()),
        StructArray::try_new(fields.clone(), columns, None)?,
        nulls,
        *sorted,
    )?))
}

/// `exists` if `wanted` is true, and `forall` if it is false: `wanted` if the function returns it for
/// any element, else NULL if it returns NULL for any, else the opposite.
fn any(array: &ArrayRef, body: &Body, wanted: bool) -> Result<ArrayRef> {
    let list = Elements::new(array)?;
    let matches = body.matches(&[&list.values], &list.rows)?;
    let mut result = BooleanBuilder::with_capacity(array.len());
    let mut first = 0;
    for (row, &n) in list.lengths.iter().enumerate() {
        let range = first..first + n;
        first += n;
        result.append_option(if array.is_null(row) {
            None
        } else if range
            .clone()
            .any(|i| matches.is_valid(i) && matches.value(i) == wanted)
        {
            Some(wanted)
        } else if range.clone().any(|i| matches.is_null(i)) {
            None
        } else {
            Some(!wanted)
        });
    }
    Ok(Arc::new(result.finish()))
}

fn aggregate(
    array: &ArrayRef,
    start: &ArrayRef,
    merge: &Body,
    finish: Option<&Body>,
    return_type: &DataType,
) -> Result<ArrayRef> {
    let list = Elements::new(array)?;
    // With the longest arrays first, the rows that have an element at a position are a prefix.
    let mut order: Vec<u32> = (0..array.len() as u32)
        .filter(|&row| array.is_valid(row as usize))
        .collect();
    if order.is_empty() {
        return Ok(new_null_array(return_type, array.len()));
    }
    let length = |row: u32| list.lengths[row as usize];
    order.sort_by_key(|&row| std::cmp::Reverse(length(row)));
    let starts = list.starts();
    let all_rows = UInt32Array::from(order.clone());

    let mut state = take(start, &all_rows, None)?;
    // The results of the rows that have no more elements, the shortest arrays first.
    let mut done: Vec<ArrayRef> = vec![];
    for position in 0.. {
        let active = order.partition_point(|&row| length(row) > position);
        if active < state.len() {
            done.push(state.slice(active, state.len() - active));
            state = state.slice(0, active);
        }
        if active == 0 {
            break;
        }
        let indices: UInt32Array = order[..active]
            .iter()
            .map(|&row| (starts[row as usize] + position) as u32)
            .collect::<Vec<_>>()
            .into();
        let elements = take(&list.values, &indices, None)?;
        let merged = merge.evaluate(&[&state, &elements], &all_rows.slice(0, active))?;
        state = cast(&merged, start.data_type())?;
    }
    done.reverse();
    let done: Vec<&dyn Array> = done.iter().map(|a| a.as_ref()).collect();
    let mut result = concat(&done)?;
    if let Some(finish) = finish {
        result = finish.evaluate(&[&result], &all_rows)?;
    }
    // Back to the order of the rows.
    let mut indices = vec![None; array.len()];
    for (i, &row) in order.iter().enumerate() {
        indices[row as usize] = Some(i as u32);
    }
    Ok(cast(
        &take(&result, &UInt32Array::from(indices), None)?,
        return_type,
    )?)
}

fn zip_with(
    left: &ArrayRef,
    right: &ArrayRef,
    body: &Body,
    return_type: &DataType,
) -> Result<ArrayRef> {
    let nulls = NullBuffer::union(left.nulls(), right.nulls());
    let (left, right) = (Elements::new(left)?, Elements::new(right)?);
    let mut lengths = vec![];
    let (mut rows, mut l, mut r) = (vec![], vec![], vec![]);
    let (left_starts, right_starts) = (left.starts(), right.starts());
    for row in 0..left.lengths.len() {
        let n = if nulls.as_ref().is_some_and(|nulls| nulls.is_null(row)) {
            0
        } else {
            left.lengths[row].max(right.lengths[row])
        };
        lengths.push(n);
        for i in 0..n {
            rows.push(row as u32);
            l.push((i < left.lengths[row]).then(|| (left_starts[row] + i) as u32));
            r.push((i < right.lengths[row]).then(|| (right_starts[row] + i) as u32));
        }
    }
    let l = take(&left.values, &UInt32Array::from(l), None)?;
    let r = take(&right.values, &UInt32Array::from(r), None)?;
    let result = body.evaluate(&[&l, &r], &rows.into())?;
    list(return_type, &lengths, result, nulls)
}

/// Gives Spark's errors for a NULL key, and for a key that is twice in a map.
pub(crate) fn check_keys(keys: &ArrayRef, lengths: &[usize]) -> Result<()> {
    if keys.logical_null_count() > 0 {
        return exec_err!("[NULL_MAP_KEY] Cannot use null as map key. SQLSTATE: 2200E");
    }
    let converter = RowConverter::new(vec![SortField::new(keys.data_type().clone())])?;
    let encoded = converter.convert_columns(&[Arc::clone(keys)])?;
    let mut first = 0;
    for n in lengths {
        let mut seen = HashSet::with_capacity(*n);
        if let Some(i) = (first..first + n).find(|&i| !seen.insert(encoded.row(i))) {
            let key = datafusion::arrow::util::display::array_value_to_string(keys, i)?;
            return exec_err!(
                "[DUPLICATED_MAP_KEY] Duplicate map key {key} was found, please check the input \
                 data. SQLSTATE: 23505"
            );
        }
        first += n;
    }
    Ok(())
}

fn map_filter(array: &ArrayRef, body: &Body, return_type: &DataType) -> Result<ArrayRef> {
    let entries = Elements::new(array)?;
    let (keys, values) = (entries.column(0), entries.column(1));
    let matches = body.matches(&[&keys, &values], &entries.rows)?;
    let mut first = 0;
    let lengths: Vec<usize> = entries
        .lengths
        .iter()
        .map(|&n| {
            let kept = matches.slice(first, n).true_count();
            first += n;
            kept
        })
        .collect();
    let (keys, values) = (filter(&keys, &matches)?, filter(&values, &matches)?);
    map(return_type, &lengths, keys, values, entries.nulls)
}

fn map_zip_with(
    left: &ArrayRef,
    right: &ArrayRef,
    body: &Body,
    return_type: &DataType,
) -> Result<ArrayRef> {
    let nulls = NullBuffer::union(left.nulls(), right.nulls());
    let (left, right) = (Elements::new(left)?, Elements::new(right)?);
    let left_keys = left.column(0);
    let right_keys = cast(&right.column(0), left_keys.data_type())?;
    let converter = RowConverter::new(vec![SortField::new(left_keys.data_type().clone())])?;
    let left_encoded = converter.convert_columns(&[Arc::clone(&left_keys)])?;
    let right_encoded = converter.convert_columns(&[Arc::clone(&right_keys)])?;

    let (left_starts, right_starts) = (left.starts(), right.starts());
    let mut lengths = vec![];
    // The map and index of each key, and the index of its values
    let (mut rows, mut keys, mut l, mut r) = (vec![], vec![], vec![], vec![]);
    for row in 0..left.lengths.len() {
        if nulls.as_ref().is_some_and(|nulls| nulls.is_null(row)) {
            lengths.push(0);
            continue;
        }
        let first = keys.len();
        let mut found = HashMap::new();
        for i in left_starts[row]..left_starts[row] + left.lengths[row] {
            found.insert(left_encoded.row(i), keys.len());
            keys.push((0, i));
            l.push(Some(i as u32));
            r.push(None);
        }
        for i in right_starts[row]..right_starts[row] + right.lengths[row] {
            if let Some(&at) = found.get(&right_encoded.row(i)) {
                r[at] = Some(i as u32);
            } else {
                keys.push((1, i));
                l.push(None);
                r.push(Some(i as u32));
            }
        }
        lengths.push(keys.len() - first);
        rows.resize(keys.len(), row as u32);
    }
    let keys = interleave(&[left_keys.as_ref(), right_keys.as_ref()], &keys)?;
    let l = take(&left.column(1), &UInt32Array::from(l), None)?;
    let r = take(&right.column(1), &UInt32Array::from(r), None)?;
    let values = body.evaluate(&[&keys, &l, &r], &rows.into())?;
    map(return_type, &lengths, keys, values, nulls)
}

/// Two sorted runs of one row that are being merged into one.
struct Merge {
    row: u32,
    left: std::ops::Range<usize>,
    right: std::ops::Range<usize>,
    /// Where the next element goes
    out: usize,
}

/// `array_sort` with a comparator. This is a merge sort that takes one step of every merge of every
/// row at a time, so that each evaluation of the comparator has a batch of elements.
fn sort_with(array: &ArrayRef, comparator: &Body, return_type: &DataType) -> Result<ArrayRef> {
    let list = Elements::new(array)?;
    let starts = list.starts();
    let longest = list.lengths.iter().copied().max().unwrap_or(0);
    let mut sorted: Vec<u32> = (0..list.values.len() as u32).collect();
    let mut width = 1;
    while width < longest {
        let mut next = sorted.clone();
        let mut merges = vec![];
        for (row, (&start, &n)) in starts.iter().zip(&list.lengths).enumerate() {
            for left in (start..start + n).step_by(2 * width) {
                let middle = left + width;
                let end = (middle + width).min(start + n);
                if middle < end {
                    merges.push(Merge {
                        row: row as u32,
                        left: left..middle,
                        right: middle..end,
                        out: left,
                    });
                }
            }
        }
        while !merges.is_empty() {
            let heads = |head: fn(&Merge) -> usize| -> Result<ArrayRef> {
                let indices: Vec<u32> = merges.iter().map(|m| sorted[head(m)]).collect();
                Ok(take(&list.values, &UInt32Array::from(indices), None)?)
            };
            let (left, right) = (heads(|m| m.left.start)?, heads(|m| m.right.start)?);
            let rows: Vec<u32> = merges.iter().map(|m| m.row).collect();
            let order = comparator.evaluate(&[&left, &right], &rows.into())?;
            if order.logical_null_count() > 0 {
                return exec_err!(
                    "[COMPARATOR_RETURNS_NULL] The comparator has returned a NULL for a comparison \
                     of two elements. It should return a positive integer for \"greater than\", 0 \
                     for \"equal\" and a negative integer for \"less than\". SQLSTATE: 22004"
                );
            }
            let order = cast(&order, &DataType::Int32)?;
            let order = order.as_primitive::<Int32Type>().values();
            for (m, order) in merges.iter_mut().zip(order) {
                // Equal elements keep their order.
                let from = match order.cmp(&0) {
                    Ordering::Greater => &mut m.right,
                    _ => &mut m.left,
                };
                next[m.out] = sorted[from.start];
                from.start += 1;
                m.out += 1;
            }
            merges.retain(|m| {
                if !m.left.is_empty() && !m.right.is_empty() {
                    return true;
                }
                let rest = m.left.clone().chain(m.right.clone());
                for (out, i) in (m.out..).zip(rest) {
                    next[out] = sorted[i];
                }
                false
            });
        }
        sorted = next;
        width *= 2;
    }
    let values = take(&list.values, &UInt32Array::from(sorted), None)?;
    list.list_of(return_type, values)
}

/// `array_sort` without a comparator, which puts NULL elements last, where `sort_array` puts them
/// first. Otherwise they have the same order.
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct SparkArraySort {
    sort_array: SparkSortArray,
}

/// `array_sort` without a comparator.
pub fn array_sort() -> Arc<ScalarUDF> {
    Arc::new(ScalarUDF::new_from_impl(SparkArraySort {
        sort_array: SparkSortArray::new(),
    }))
}

impl ScalarUDFImpl for SparkArraySort {
    fn name(&self) -> &str {
        "array_sort"
    }

    fn signature(&self) -> &Signature {
        self.sort_array.signature()
    }

    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        if arg_types.len() != 1 {
            return plan_err!("array_sort takes an array, and optionally a lambda function");
        }
        self.sort_array.coerce_types(arg_types)
    }

    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType> {
        self.sort_array.return_type(arg_types)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let sorted = self.sort_array.invoke_with_args(args)?.into_array(1)?;
        let DataType::List(_) = sorted.data_type() else {
            return Ok(ColumnarValue::Array(sorted));
        };
        let list = Elements::new(&sorted)?;
        if list.values.logical_null_count() == 0 {
            return Ok(ColumnarValue::Array(sorted));
        }
        let nulls = list.values.logical_nulls();
        let is_null = |i: &u32| nulls.as_ref().is_some_and(|n| n.is_null(*i as usize));
        let mut indices: Vec<u32> = (0..list.values.len() as u32).collect();
        for (start, n) in list.starts().into_iter().zip(&list.lengths) {
            let row = &mut indices[start..start + n];
            let first = row.partition_point(is_null);
            row.rotate_left(first);
        }
        let values = take(&list.values, &UInt32Array::from(indices), None)?;
        Ok(ColumnarValue::Array(
            list.list_of(sorted.data_type(), values)?,
        ))
    }
}
