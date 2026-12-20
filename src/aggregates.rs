// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Spark's aggregate functions that neither datafusion-spark nor DataFusion has, or for which
//! DataFusion returns another type.

use std::cmp::Ordering;
use std::collections::HashMap;
use std::fmt::Debug;
use std::mem::size_of;
use std::sync::Arc;

use datafusion::arrow::array::{
    make_comparator, Array, ArrayRef, AsArray, Float64Array, Int64Array, RecordBatch,
    RecordBatchOptions, StructArray, UInt32Array,
};
use datafusion::arrow::compute::{
    cast, concat, filter, is_not_null, sort_to_indices, take, SortOptions,
};
use datafusion::arrow::datatypes::{DataType, Field, FieldRef, Float64Type, Int64Type, Schema};
use datafusion::common::{exec_err, not_impl_err, plan_err, Result, ScalarValue};
use datafusion::logical_expr::function::{AccumulatorArgs, StateFieldsArgs};
use datafusion::logical_expr::{
    Accumulator, AggregateUDF, AggregateUDFImpl, Signature, Volatility,
};

/// The functions of this module.
pub fn aggregate_functions() -> Vec<Arc<AggregateUDF>> {
    let functions = [
        ("max_by", Kind::By(Ordering::Greater)),
        ("min_by", Kind::By(Ordering::Less)),
        ("mode", Kind::Mode),
        ("count_if", Kind::CountIf),
        ("skewness", Kind::Skewness),
        ("kurtosis", Kind::Kurtosis),
        ("median", Kind::Median),
        ("percentile", Kind::Percentile),
        ("percentile_cont", Kind::PercentileCont),
        ("percentile_disc", Kind::PercentileDisc),
        ("percentile_approx", Kind::PercentileApprox),
        ("bitmap_construct_agg", Kind::BitmapOfPositions),
        ("bitmap_or_agg", Kind::BitmapOr),
        ("bitmap_and_agg", Kind::BitmapAnd),
        ("histogram_numeric", Kind::Histogram),
    ];
    let functions = functions.map(|(name, kind)| {
        Arc::new(AggregateUDF::new_from_impl(Aggregate {
            name,
            kind,
            signature: Signature::user_defined(Volatility::Immutable),
        }))
    });
    functions.into()
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum Kind {
    /// The value where another one is the greatest or the least.
    By(Ordering),
    Mode,
    CountIf,
    Skewness,
    Kurtosis,
    Median,
    Percentile,
    PercentileCont,
    PercentileDisc,
    PercentileApprox,
    BitmapOfPositions,
    BitmapOr,
    BitmapAnd,
    Histogram,
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct Aggregate {
    name: &'static str,
    kind: Kind,
    signature: Signature,
}

impl Aggregate {
    fn is_percentile(&self) -> bool {
        matches!(
            self.kind,
            Kind::Median
                | Kind::Percentile
                | Kind::PercentileCont
                | Kind::PercentileDisc
                | Kind::PercentileApprox
        )
    }
}

fn list_of(item: DataType) -> DataType {
    DataType::List(Arc::new(Field::new_list_field(item, true)))
}

impl AggregateUDFImpl for Aggregate {
    fn name(&self) -> &str {
        self.name
    }

    fn aliases(&self) -> &[String] {
        static APPROX: std::sync::LazyLock<Vec<String>> =
            std::sync::LazyLock::new(|| vec!["approx_percentile".into()]);
        match self.kind {
            Kind::PercentileApprox => &APPROX,
            _ => &[],
        }
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        let mismatch = || {
            plan_err!(
                "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] `{}` does not take {arg_types:?}. \
                 SQLSTATE: 42K09",
                self.name
            )
        };
        let number = |t: &DataType| t.is_numeric() || t.is_string() || t.is_null();
        let share = |t: &DataType| match t {
            DataType::List(item) if number(item.data_type()) => Some(list_of(DataType::Float64)),
            t if number(t) => Some(DataType::Float64),
            _ => None,
        };
        Ok(match (self.kind, arg_types) {
            (Kind::By(_), [_, _]) | (Kind::Mode, [_] | [_, DataType::Boolean]) => {
                arg_types.to_vec()
            }
            (Kind::CountIf, [DataType::Boolean | DataType::Null]) => vec![DataType::Boolean],
            (Kind::Skewness | Kind::Kurtosis | Kind::Median, [t]) if number(t) => {
                vec![DataType::Float64]
            }
            (Kind::BitmapOfPositions, [t]) if number(t) => vec![DataType::Int64],
            (Kind::BitmapOr | Kind::BitmapAnd, [DataType::Binary | DataType::Null]) => {
                vec![DataType::Binary]
            }
            (Kind::Percentile, [t, p, rest @ ..]) if number(t) && rest.len() < 2 => {
                let (Some(p), true) = (share(p), rest.iter().all(number)) else {
                    return mismatch();
                };
                let frequency = rest.iter().map(|_| DataType::Int64);
                [DataType::Float64, p]
                    .into_iter()
                    .chain(frequency)
                    .collect()
            }
            (Kind::PercentileCont | Kind::PercentileDisc, [t, p]) if number(t) && number(p) => {
                vec![DataType::Float64; 2]
            }
            (Kind::Histogram, [t, bins]) if (t.is_numeric() || t.is_null()) && number(bins) => {
                vec![t.clone(), DataType::Int32]
            }
            (Kind::PercentileApprox, [t, p, rest @ ..]) if rest.len() < 2 => {
                let value = if t.is_string() {
                    DataType::Float64
                } else {
                    t.clone()
                };
                if !(value.is_numeric() || value.is_temporal() || value.is_null()) {
                    return mismatch();
                }
                let (Some(p), true) = (share(p), rest.iter().all(number)) else {
                    return mismatch();
                };
                let accuracy = rest.iter().map(|_| DataType::Int64);
                [value, p].into_iter().chain(accuracy).collect()
            }
            _ => return mismatch(),
        })
    }

    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType> {
        let many = matches!(arg_types.get(1), Some(DataType::List(_)));
        let each = match self.kind {
            Kind::By(_) | Kind::Mode => return Ok(arg_types[0].clone()),
            Kind::CountIf => DataType::Int64,
            Kind::Skewness | Kind::Kurtosis => DataType::Float64,
            Kind::BitmapOfPositions | Kind::BitmapOr | Kind::BitmapAnd => DataType::Binary,
            Kind::PercentileApprox => arg_types[0].clone(),
            Kind::Histogram => {
                let x = Field::new("x", arg_types[0].clone(), true);
                let y = Field::new("y", DataType::Float64, true);
                return Ok(list_of(DataType::Struct(vec![x, y].into())));
            }
            _ => DataType::Float64,
        };
        Ok(if many { list_of(each) } else { each })
    }

    fn is_nullable(&self) -> bool {
        self.kind != Kind::CountIf
    }

    fn default_value(&self, data_type: &DataType) -> Result<ScalarValue> {
        match self.kind {
            Kind::CountIf => Ok(ScalarValue::from(0i64)),
            _ => ScalarValue::try_from(data_type),
        }
    }

    fn supports_within_group_clause(&self) -> bool {
        matches!(
            self.kind,
            Kind::Mode | Kind::PercentileCont | Kind::PercentileDisc
        )
    }

    fn state_fields(&self, args: StateFieldsArgs) -> Result<Vec<FieldRef>> {
        let input = |i: usize| args.input_fields[i].data_type().clone();
        let types = match self.kind {
            Kind::By(_) => vec![input(0), input(1)],
            Kind::Mode => vec![list_of(input(0)), list_of(DataType::Int64)],
            Kind::CountIf => vec![DataType::Int64],
            Kind::Skewness | Kind::Kurtosis => vec![DataType::Float64; 5],
            Kind::BitmapOfPositions | Kind::BitmapOr | Kind::BitmapAnd => vec![DataType::Binary],
            Kind::Histogram => vec![list_of(DataType::Float64); 2],
            _ => vec![list_of(input(0)), list_of(DataType::Int64)],
        };
        let field = |(i, t)| Arc::new(Field::new(format!("{}[{i}]", args.name), t, true));
        Ok(types.into_iter().enumerate().map(field).collect())
    }

    fn accumulator(&self, args: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
        if args.is_distinct && !matches!(self.kind, Kind::By(_)) {
            return not_impl_err!("{}(DISTINCT ..)", self.name);
        }
        let input = |i: usize| args.expr_fields[i].data_type().clone();
        let descending = args.order_bys.first().is_some_and(|o| o.options.descending);
        if self.is_percentile() {
            let mut shares = match self.kind {
                Kind::Median => vec![0.5],
                _ => self.percentages(&constant(&args, 1)?)?,
            };
            if descending && self.kind == Kind::PercentileCont {
                shares[0] = 1.0 - shares[0];
            }
            return Ok(Box::new(Percentiles {
                kind: self.kind,
                shares,
                descending,
                data_type: input(0),
                return_type: args.return_type().clone(),
                values: vec![],
                frequencies: vec![],
                has_frequencies: self.kind == Kind::Percentile && args.exprs.len() == 3,
            }));
        }
        Ok(match self.kind {
            Kind::By(order) => Box::new(By {
                order,
                value: ScalarValue::try_from(&input(0))?,
                by: ScalarValue::try_from(&input(1))?,
            }),
            Kind::Mode => Box::new(Mode {
                data_type: input(0),
                descending,
                counts: HashMap::new(),
            }),
            Kind::CountIf => Box::new(CountIf(0)),
            Kind::Histogram => match constant(&args, 1)? {
                ScalarValue::Int32(Some(limit)) if limit >= 2 => Box::new(Histogram {
                    limit: limit as usize,
                    bins: vec![],
                    random: JavaRandom::new(31183),
                    return_type: args.return_type().clone(),
                }),
                limit => {
                    return exec_err!("histogram_numeric needs at least 2 bins, but got {limit}")
                }
            },
            Kind::Skewness | Kind::Kurtosis => Box::new(Moments {
                kind: self.kind,
                state: [0.0; 5],
            }),
            _ => Box::new(Bitmap {
                kind: self.kind,
                bits: vec![
                    if self.kind == Kind::BitmapAnd {
                        0xff
                    } else {
                        0
                    };
                    BITMAP_BYTES
                ],
            }),
        })
    }
}

/// The value of an argument that has to be constant.
fn constant(args: &AccumulatorArgs, i: usize) -> Result<ScalarValue> {
    let options = RecordBatchOptions::new().with_row_count(Some(1));
    let row = RecordBatch::try_new_with_options(Arc::new(Schema::empty()), vec![], &options)?;
    match args.exprs[i].evaluate(&row) {
        Ok(value) => ScalarValue::try_from_array(&value.into_array(1)?, 0),
        Err(_) => exec_err!(
            "[DATATYPE_MISMATCH.NON_FOLDABLE_INPUT] The arguments after the first of {} must be \
             constant. SQLSTATE: 42K09",
            args.name
        ),
    }
}

impl Aggregate {
    fn percentages(&self, value: &ScalarValue) -> Result<Vec<f64>> {
        let items = match value {
            ScalarValue::List(list) if list.is_valid(0) => list.value(0),
            other => other.to_array()?,
        };
        let in_range = |p: &Option<f64>| p.is_some_and(|p| (0.0..=1.0).contains(&p));
        match items.as_primitive_opt::<Float64Type>() {
            Some(items) if items.iter().all(|p| in_range(&p)) => Ok(items.values().to_vec()),
            _ => exec_err!(
                "[DATATYPE_MISMATCH.VALUE_OUT_OF_RANGE] The percentages of {} must be between 0.0 \
                 and 1.0, but got {value}. SQLSTATE: 42K09",
                self.name
            ),
        }
    }
}

#[derive(Debug)]
struct By {
    order: Ordering,
    value: ScalarValue,
    by: ScalarValue,
}

impl Accumulator for By {
    /// The last of several that are equal counts, as in Spark.
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        let (values, by) = (&values[0], &values[1]);
        let nulls = by.logical_nulls();
        let compare = make_comparator(by, by, SortOptions::default())?;
        let mut best = None;
        for row in 0..by.len() {
            if nulls.as_ref().is_some_and(|n| n.is_null(row)) {
                continue;
            }
            if best.is_none_or(|b| compare(b, row) != self.order) {
                best = Some(row);
            }
        }
        let Some(best) = best else {
            return Ok(());
        };
        if !self.by.is_null() {
            let current = self.by.to_array()?;
            if make_comparator(&current, by, SortOptions::default())?(0, best) == self.order {
                return Ok(());
            }
        }
        self.by = ScalarValue::try_from_array(by, best)?;
        self.value = ScalarValue::try_from_array(values, best)?;
        Ok(())
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
        self.update_batch(states)
    }

    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        Ok(vec![self.value.clone(), self.by.clone()])
    }

    fn evaluate(&mut self) -> Result<ScalarValue> {
        Ok(self.value.clone())
    }

    fn size(&self) -> usize {
        size_of::<Self>() + self.value.size() + self.by.size()
    }
}

/// The items of the list in each row, without those of rows that are NULL.
fn items(lists: &ArrayRef) -> Vec<ArrayRef> {
    let lists = lists.as_list::<i32>();
    lists.iter().flatten().collect()
}

#[derive(Debug)]
struct Mode {
    data_type: DataType,
    descending: bool,
    counts: HashMap<ScalarValue, i64>,
}

impl Mode {
    fn add(&mut self, values: &ArrayRef, count: impl Fn(usize) -> i64) -> Result<()> {
        for row in 0..values.len() {
            let value = ScalarValue::try_from_array(values, row)?;
            if !value.is_null() {
                *self.counts.entry(value).or_default() += count(row);
            }
        }
        Ok(())
    }
}

impl Accumulator for Mode {
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        self.add(&values[0], |_| 1)
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
        for (values, counts) in items(&states[0]).iter().zip(items(&states[1])) {
            let counts = counts.as_primitive::<Int64Type>();
            self.add(values, |row| counts.value(row))?;
        }
        Ok(())
    }

    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        let values: Vec<_> = self.counts.keys().cloned().collect();
        let counts: Vec<_> = self
            .counts
            .values()
            .map(|n| ScalarValue::from(*n))
            .collect();
        Ok(vec![
            ScalarValue::List(ScalarValue::new_list(&values, &self.data_type, true)),
            ScalarValue::List(ScalarValue::new_list(&counts, &DataType::Int64, true)),
        ])
    }

    /// Of values that are as common, the first in their order, where Spark returns any of them.
    fn evaluate(&mut self) -> Result<ScalarValue> {
        let mode = self.counts.iter().max_by(|(a, n), (b, m)| {
            let order = a.partial_cmp(b).unwrap_or(Ordering::Equal);
            let order = if self.descending {
                order
            } else {
                order.reverse()
            };
            n.cmp(m).then(order)
        });
        match mode {
            Some((value, _)) => Ok(value.clone()),
            None => ScalarValue::try_from(&self.data_type),
        }
    }

    fn size(&self) -> usize {
        let entries = self.counts.keys().map(|v| v.size() + size_of::<i64>());
        size_of::<Self>() + entries.sum::<usize>()
    }
}

#[derive(Debug)]
struct CountIf(i64);

impl Accumulator for CountIf {
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        self.0 += values[0].as_boolean().true_count() as i64;
        Ok(())
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
        self.0 += states[0]
            .as_primitive::<Int64Type>()
            .iter()
            .flatten()
            .sum::<i64>();
        Ok(())
    }

    fn retract_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        self.0 -= values[0].as_boolean().true_count() as i64;
        Ok(())
    }

    fn supports_retract_batch(&self) -> bool {
        true
    }

    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        Ok(vec![self.0.into()])
    }

    fn evaluate(&mut self) -> Result<ScalarValue> {
        Ok(self.0.into())
    }

    fn size(&self) -> usize {
        size_of::<Self>()
    }
}

/// The count, the mean and the second to fourth central moments, as in Spark's
/// `CentralMomentAgg`.
#[derive(Debug)]
struct Moments {
    kind: Kind,
    state: [f64; 5],
}

impl Accumulator for Moments {
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        for x in values[0].as_primitive::<Float64Type>().iter().flatten() {
            let [n, mean, m2, m3, m4] = self.state;
            let n = n + 1.0;
            let delta = x - mean;
            let step = delta / n;
            let (delta2, step2) = (delta * delta, step * step);
            let m2 = m2 + delta * (delta - step);
            let m3 = m3 - 3.0 * step * m2 + delta * (delta2 - step2);
            let m4 =
                m4 - 4.0 * step * m3 - 6.0 * step2 * m2 + delta * (delta * delta2 - step * step2);
            self.state = [n, mean + step, m2, m3, m4];
        }
        Ok(())
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
        for row in 0..states[0].len() {
            let other = |i: usize| states[i].as_primitive::<Float64Type>().value(row);
            let [n1, mean1, m2a, m3a, m4a] = self.state;
            let [n2, mean2, m2b, m3b, m4b] = [other(0), other(1), other(2), other(3), other(4)];
            if n2 == 0.0 {
                continue;
            }
            let n = n1 + n2;
            let delta = mean2 - mean1;
            let step = delta / n;
            self.state = [
                n,
                mean1 + step * n2,
                m2a + m2b + delta * step * n1 * n2,
                m3a + m3b
                    + step * step * delta * n1 * n2 * (n1 - n2)
                    + 3.0 * step * (n1 * m2b - n2 * m2a),
                m4a + m4b
                    + step * step * step * delta * n1 * n2 * (n1 * n1 - n1 * n2 + n2 * n2)
                    + 6.0 * step * step * (n1 * n1 * m2b + n2 * n2 * m2a)
                    + 4.0 * step * (n1 * m3b - n2 * m3a),
            ];
        }
        Ok(())
    }

    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        Ok(self.state.iter().map(|s| ScalarValue::from(*s)).collect())
    }

    fn evaluate(&mut self) -> Result<ScalarValue> {
        let [n, _, m2, m3, m4] = self.state;
        let value = match self.kind {
            _ if n == 0.0 || m2 == 0.0 => None,
            Kind::Skewness => Some(n.sqrt() * m3 / (m2 * m2 * m2).sqrt()),
            _ => Some(n * m4 / (m2 * m2) - 3.0),
        };
        Ok(ScalarValue::Float64(value))
    }

    fn size(&self) -> usize {
        size_of::<Self>()
    }
}

/// Every value of a group. Spark's `percentile_approx` keeps fewer, and here it is exact.
#[derive(Debug)]
struct Percentiles {
    kind: Kind,
    /// The percentages, from 0 to 1.
    shares: Vec<f64>,
    descending: bool,
    data_type: DataType,
    return_type: DataType,
    values: Vec<ArrayRef>,
    /// How many times each value counts, if the function has that argument.
    frequencies: Vec<ArrayRef>,
    has_frequencies: bool,
}

impl Percentiles {
    fn all(&self, arrays: &[ArrayRef], data_type: &DataType) -> Result<ArrayRef> {
        if arrays.is_empty() {
            return Ok(datafusion::arrow::array::new_empty_array(data_type));
        }
        let arrays: Vec<&dyn Array> = arrays.iter().map(|a| a.as_ref()).collect();
        Ok(concat(&arrays)?)
    }

    fn at(&self, sorted: &ArrayRef, ends: &[i64], share: f64) -> Result<ScalarValue> {
        let total = *ends.last().expect("there is a value");
        // The value with `position` others before it.
        let value = |position: i64| {
            ScalarValue::try_from_array(sorted, ends.partition_point(|e| *e <= position))
        };
        if matches!(self.kind, Kind::PercentileDisc | Kind::PercentileApprox) {
            return value(((share * total as f64).ceil() as i64 - 1).max(0));
        }
        let position = share * (total - 1) as f64;
        let (low, high) = (position.floor(), position.ceil());
        let (below, above) = (value(low as i64)?, value(high as i64)?);
        match (&below, &above) {
            (ScalarValue::Float64(Some(a)), ScalarValue::Float64(Some(b)))
                if low != high && a != b =>
            {
                Ok(ScalarValue::from(
                    (high - position) * a + (position - low) * b,
                ))
            }
            _ => Ok(below),
        }
    }
}

impl Accumulator for Percentiles {
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        let mut keep = is_not_null(&values[0])?;
        if self.has_frequencies {
            let frequencies = values[2].as_primitive::<Int64Type>();
            if frequencies.iter().flatten().any(|n| n < 0) {
                return exec_err!("Negative values found in the frequencies of percentile");
            }
            let positive = frequencies.iter().map(|n| Some(n.is_some_and(|n| n > 0)));
            keep = datafusion::arrow::compute::and(&keep, &positive.collect())?;
            self.frequencies.push(filter(&values[2], &keep)?);
        }
        self.values.push(filter(&values[0], &keep)?);
        Ok(())
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
        self.values.extend(items(&states[0]));
        self.frequencies.extend(items(&states[1]));
        Ok(())
    }

    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        let list = |values: ArrayRef| -> Result<ScalarValue> {
            let field = Arc::new(Field::new_list_field(values.data_type().clone(), true));
            let offsets = datafusion::arrow::buffer::OffsetBuffer::from_lengths([values.len()]);
            let list = datafusion::arrow::array::ListArray::try_new(field, offsets, values, None)?;
            Ok(ScalarValue::List(Arc::new(list)))
        };
        Ok(vec![
            list(self.all(&self.values, &self.data_type)?)?,
            list(self.all(&self.frequencies, &DataType::Int64)?)?,
        ])
    }

    fn evaluate(&mut self) -> Result<ScalarValue> {
        let values = self.all(&self.values, &self.data_type)?;
        if values.is_empty() {
            return ScalarValue::try_from(&self.return_type);
        }
        let options = SortOptions {
            descending: self.descending && self.kind == Kind::PercentileDisc,
            nulls_first: false,
        };
        let order: UInt32Array = sort_to_indices(&values, Some(options), None)?;
        let sorted = take(&values, &order, None)?;
        // How many values there are up to and with each one.
        let mut end = 0;
        let ends: Vec<i64> = if self.has_frequencies {
            let frequencies = take(
                &self.all(&self.frequencies, &DataType::Int64)?,
                &order,
                None,
            )?;
            let frequencies: &Int64Array = frequencies.as_primitive();
            let ends = frequencies.values().iter().map(|n| {
                end += n;
                end
            });
            ends.collect()
        } else {
            (1..=values.len() as i64).collect()
        };
        let found = self
            .shares
            .iter()
            .map(|share| self.at(&sorted, &ends, *share));
        let found = found.collect::<Result<Vec<_>>>()?;
        Ok(match &self.return_type {
            DataType::List(item) => {
                ScalarValue::List(ScalarValue::new_list(&found, item.data_type(), true))
            }
            _ => found[0].clone(),
        })
    }

    fn size(&self) -> usize {
        let arrays = self.values.iter().chain(&self.frequencies);
        size_of::<Self>() + arrays.map(|a| a.get_array_memory_size()).sum::<usize>()
    }
}

/// The size of Spark's bitmaps.
const BITMAP_BYTES: usize = 4096;

#[derive(Debug)]
struct Bitmap {
    kind: Kind,
    bits: Vec<u8>,
}

impl Bitmap {
    fn combine(&mut self, bitmaps: &ArrayRef) {
        for bitmap in bitmaps.as_binary::<i32>().iter().flatten() {
            let bytes = bitmap.iter().copied().chain(std::iter::repeat(0));
            for (bits, byte) in self.bits.iter_mut().zip(bytes) {
                if self.kind == Kind::BitmapAnd {
                    *bits &= byte;
                } else {
                    *bits |= byte;
                }
            }
        }
    }
}

impl Accumulator for Bitmap {
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        if self.kind != Kind::BitmapOfPositions {
            self.combine(&values[0]);
            return Ok(());
        }
        for position in values[0].as_primitive::<Int64Type>().iter().flatten() {
            let bit = usize::try_from(position)
                .ok()
                .filter(|p| *p < BITMAP_BYTES * 8);
            let Some(bit) = bit else {
                return exec_err!(
                    "[INVALID_BITMAP_POSITION] The 0-indexed bitmap position {position} is out of \
                     bounds. The bitmap has {} bits ({BITMAP_BYTES} bytes). SQLSTATE: 22003",
                    BITMAP_BYTES * 8
                );
            };
            self.bits[bit / 8] |= 1 << (bit % 8);
        }
        Ok(())
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
        self.combine(&states[0]);
        Ok(())
    }

    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        Ok(vec![self.evaluate()?])
    }

    fn evaluate(&mut self) -> Result<ScalarValue> {
        Ok(ScalarValue::Binary(Some(self.bits.clone())))
    }

    fn size(&self) -> usize {
        size_of::<Self>() + self.bits.len()
    }
}

/// `java.util.Random`, with which Spark chooses between bins that are as close.
#[derive(Debug)]
struct JavaRandom(u64);

impl JavaRandom {
    const MULTIPLIER: u64 = 0x5DEECE66D;
    const MASK: u64 = (1 << 48) - 1;

    fn new(seed: u64) -> Self {
        Self((seed ^ Self::MULTIPLIER) & Self::MASK)
    }

    fn next(&mut self, bits: u32) -> u64 {
        self.0 = (self.0.wrapping_mul(Self::MULTIPLIER) + 0xB) & Self::MASK;
        self.0 >> (48 - bits)
    }

    fn next_double(&mut self) -> f64 {
        ((self.next(26) << 27) + self.next(27)) as f64 / (1u64 << 53) as f64
    }
}

/// Spark's `NumericHistogram`: the centers of the bins in order, and how many values each has.
#[derive(Debug)]
struct Histogram {
    limit: usize,
    bins: Vec<(f64, f64)>,
    random: JavaRandom,
    return_type: DataType,
}

impl Histogram {
    /// Joins the closest bins until there are no more than the limit.
    fn trim(&mut self) {
        while self.bins.len() > self.limit {
            let gap = |i: usize| self.bins[i + 1].0 - self.bins[i].0;
            let (mut closest, mut smallest, mut ties) = (0, gap(0), 1.0);
            for i in 1..self.bins.len() - 1 {
                if gap(i) < smallest {
                    (closest, smallest, ties) = (i, gap(i), 1.0);
                } else if gap(i) == smallest {
                    ties += 1.0;
                    if self.random.next_double() <= 1.0 / ties {
                        closest = i;
                    }
                }
            }
            let (x2, y2) = self.bins.remove(closest + 1);
            let (x1, y1) = self.bins[closest];
            self.bins[closest] = ((x1 * y1 + x2 * y2) / (y1 + y2), y1 + y2);
        }
    }
}

impl Accumulator for Histogram {
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        let values = cast(&values[0], &DataType::Float64)?;
        for x in values.as_primitive::<Float64Type>().iter().flatten() {
            let at = self.bins.partition_point(|(center, _)| *center < x);
            match self.bins.get_mut(at) {
                Some((center, count)) if *center == x => *count += 1.0,
                _ => {
                    self.bins.insert(at, (x, 1.0));
                    self.trim();
                }
            }
        }
        Ok(())
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
        for (centers, counts) in items(&states[0]).iter().zip(items(&states[1])) {
            let centers = centers.as_primitive::<Float64Type>().values().iter();
            let counts = counts.as_primitive::<Float64Type>().values().iter();
            self.bins.extend(centers.copied().zip(counts.copied()));
            self.bins.sort_by(|a, b| a.0.total_cmp(&b.0));
            self.trim();
        }
        Ok(())
    }

    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        let list = |values: Vec<f64>| {
            let values: Vec<_> = values.into_iter().map(ScalarValue::from).collect();
            ScalarValue::List(ScalarValue::new_list(&values, &DataType::Float64, true))
        };
        Ok(vec![
            list(self.bins.iter().map(|b| b.0).collect()),
            list(self.bins.iter().map(|b| b.1).collect()),
        ])
    }

    fn evaluate(&mut self) -> Result<ScalarValue> {
        let DataType::List(item) = &self.return_type else {
            return exec_err!("histogram_numeric returns an array");
        };
        let DataType::Struct(fields) = item.data_type() else {
            return exec_err!("histogram_numeric returns an array of structs");
        };
        if self.bins.is_empty() {
            return ScalarValue::try_from(&self.return_type);
        }
        let centers = Float64Array::from_iter_values(self.bins.iter().map(|b| b.0));
        let counts = Float64Array::from_iter_values(self.bins.iter().map(|b| b.1));
        let centers = cast(&centers, fields[0].data_type())?;
        let bins = StructArray::try_new(fields.clone(), vec![centers, Arc::new(counts)], None)?;
        let bins: Vec<_> = (0..bins.len())
            .map(|row| ScalarValue::try_from_array(&bins, row))
            .collect::<Result<_>>()?;
        let list = ScalarValue::new_list(&bins, item.data_type(), true);
        Ok(ScalarValue::List(list))
    }

    fn size(&self) -> usize {
        size_of::<Self>() + self.bins.capacity() * size_of::<(f64, f64)>()
    }
}
