// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Arithmetic of `INTERVAL DAY TO SECOND` and `INTERVAL YEAR TO MONTH`, which are a `Duration` of
//! microseconds and a number of months in Arrow, and of times with them.
//!
//! An overflow is an error whatever the ANSI mode, as in Spark.

use std::sync::Arc;

use chrono::{Datelike, Days, Months, NaiveDate, NaiveDateTime, TimeDelta};
use datafusion::arrow::array::{
    Array, ArrayRef, AsArray, Date32Array, DurationMicrosecondArray, Float64Array, Int64Array,
    IntervalYearMonthArray, TimestampMicrosecondArray,
};
use datafusion::arrow::compute::try_binary;
use datafusion::arrow::datatypes::FieldRef;
use datafusion::arrow::datatypes::{
    i256, DataType, Date32Type, Decimal128Type, DurationMicrosecondType, Float64Type, Int64Type,
    IntervalUnit, IntervalYearMonthType, TimeUnit, TimestampMicrosecondType,
};
use datafusion::arrow::error::ArrowError;
use datafusion::common::{exec_err, plan_err, DFSchema, Result};
use datafusion::logical_expr::{
    cast, lit, ColumnarValue, Expr, ExprSchemable, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDF,
    ScalarUDFImpl, Signature,
};
use datafusion::sql::sqlparser::ast::BinaryOperator;

use crate::datetime::{utc, Zone};
use crate::time_of_day;
use crate::udf::Arg::{Any, Long, Text};
use crate::udf::{function, Call};

pub fn interval_functions() -> Vec<Arc<ScalarUDF>> {
    vec![
        multiply(),
        divide(),
        abs(),
        sign(),
        plus_duration(),
        plus_days(),
        timestampadd(),
        timestampdiff(),
        Arc::new(ScalarUDF::new_from_impl(TryMakeInterval(
            datafusion_spark::function::datetime::make_interval(),
        ))),
    ]
}

/// Spark's `try_make_interval`. datafusion-spark's `make_interval` already gives NULL where Spark's
/// fails, so this is the same function under the name that executors look for.
#[derive(Debug, PartialEq, Eq, Hash)]
struct TryMakeInterval(Arc<ScalarUDF>);

impl ScalarUDFImpl for TryMakeInterval {
    fn name(&self) -> &str {
        "try_make_interval"
    }

    fn signature(&self) -> &Signature {
        self.0.signature()
    }

    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        if arg_types.is_empty() {
            return plan_err!(
                "[WRONG_NUM_ARGS.WITHOUT_SUGGESTION] The `try_make_interval` requires [1, 2, 3, 4, \
                 5, 6, 7] parameters but the actual number is 0. SQLSTATE: 42605"
            );
        }
        self.0.coerce_types(arg_types)
    }

    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType> {
        self.0.return_type(arg_types)
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        self.0.return_field_from_args(args)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        self.0.invoke_with_args(args)
    }
}

fn first(args: &[DataType]) -> Result<DataType> {
    Ok(args[0].clone())
}

fn multiply() -> Arc<ScalarUDF> {
    function("interval_multiply", &[Any, Any], 0, first, |call| {
        scale(call, false)
    })
}

fn divide() -> Arc<ScalarUDF> {
    function("interval_divide", &[Any, Any], 0, first, |call| {
        scale(call, true)
    })
}

pub fn abs() -> Arc<ScalarUDF> {
    function("interval_abs", &[Any], 0, first, |call| {
        let intervals = Intervals::of(&call.args[0])?;
        intervals.map(call, |_, v| Ok(Some(i128::from(v).abs())))
    })
}

pub fn sign() -> Arc<ScalarUDF> {
    let double = |_: &[DataType]| Ok(DataType::Float64);
    function("interval_sign", &[Any], 0, double, |call| {
        let intervals = Intervals::of(&call.args[0])?;
        let signs = (0..call.rows).map(|row| intervals.value(row).map(|v| v.signum() as f64));
        Ok(Arc::new(signs.collect::<Float64Array>()))
    })
}

/// `timestamp + duration`, in which whole days keep the local time when the clocks change.
fn plus_duration() -> Arc<ScalarUDF> {
    function("timestamp_plus_duration", &[Any, Any], 0, first, |call| {
        let durations = call.args[1].as_primitive::<DurationMicrosecondType>();
        add(call, 0, |row| {
            Ok(durations.is_valid(row).then(|| {
                let micros = durations.value(row);
                Step {
                    months: 0,
                    days: micros / DAY,
                    micros: micros % DAY,
                }
            }))
        })
    })
}

/// `date + duration`, for a duration of whole days.
fn plus_days() -> Arc<ScalarUDF> {
    function("date_plus_duration", &[Any, Any], 0, first, |call| {
        let dates = call.args[0].as_primitive::<Date32Type>();
        let durations = call.args[1].as_primitive::<DurationMicrosecondType>();
        let dates: Date32Array = try_binary(dates, durations, |date, micros| {
            let days = i64::from(date) + micros / DAY;
            i32::try_from(days).map_err(|_| {
                ArrowError::ArithmeticOverflow("[ARITHMETIC_OVERFLOW] integer overflow".into())
            })
        })?;
        Ok(Arc::new(dates) as ArrayRef)
    })
}

/// `timestampadd(unit, quantity, timestamp)`
pub fn timestampadd() -> Arc<ScalarUDF> {
    let third = |args: &[DataType]| Ok(args[2].clone());
    function("timestampadd", &[Text, Long, Any], 0, third, |call| {
        let units = call.args[0].as_string::<i32>();
        let quantities = call.args[1].as_primitive::<Int64Type>();
        add(call, 2, |row| {
            if units.is_null(row) || quantities.is_null(row) {
                return Ok(None);
            }
            let quantity = quantities.value(row);
            let unit = Unit::parse("timestampadd", units.value(row))?;
            let Some(size) = quantity.checked_mul(unit.size) else {
                return datetime_overflow();
            };
            let mut step = Step::default();
            match unit.of {
                Of::Micros => step.micros = size,
                Of::Days => step.days = size,
                Of::Months => step.months = size,
            }
            Ok(Some(step))
        })
    })
}

/// `timestampdiff(unit, start, end)`: the whole units between two local times.
pub fn timestampdiff() -> Arc<ScalarUDF> {
    let long = |_: &[DataType]| Ok(DataType::Int64);
    function("timestampdiff", &[Text, Any, Any], 0, long, |call| {
        let units = call.args[0].as_string::<i32>();
        let local = |arg: usize, row: usize| -> Result<NaiveDateTime> {
            let times = call.args[arg].as_primitive::<TimestampMicrosecondType>();
            let time = utc(times.value(row))?;
            Ok(match times.timezone() {
                Some(zone) => Zone::parse(Some(zone))?.at(time).local,
                None => time,
            })
        };
        let differences = (0..call.rows).map(|row| {
            if call.any_null(row) {
                return Ok(None);
            }
            let unit = Unit::parse("timestampdiff", units.value(row))?;
            let (start, end) = (local(1, row)?, local(2, row)?);
            let micros = end.and_utc().timestamp_micros() - start.and_utc().timestamp_micros();
            let whole = match unit.of {
                Of::Micros => micros,
                Of::Days => micros / DAY,
                Of::Months => months_between(start, end),
            };
            Ok(Some(whole / unit.size))
        });
        Ok(Arc::new(differences.collect::<Result<Int64Array>>()?))
    })
}

const DAY: i64 = 86_400_000_000;

/// The whole months between two times, as Java counts them: those between two dates, the second of
/// which is a day closer if the time of the day says so.
fn months_between(start: NaiveDateTime, end: NaiveDateTime) -> i64 {
    let (from, mut to) = (start.date(), end.date());
    if to > from && end.time() < start.time() {
        to = to.pred_opt().unwrap_or(to);
    } else if to < from && end.time() > start.time() {
        to = to.succ_opt().unwrap_or(to);
    }
    // 32 is more than the days of a month.
    let count =
        |d: NaiveDate| (i64::from(d.year()) * 12 + i64::from(d.month0())) * 32 + i64::from(d.day());
    (count(to) - count(from)) / 32
}

/// What a unit of time is a number of.
enum Of {
    Micros,
    Days,
    Months,
}

struct Unit {
    of: Of,
    size: i64,
}

impl Unit {
    fn parse(function: &str, name: &str) -> Result<Self> {
        let (of, size) = match name.to_ascii_uppercase().as_str() {
            "MICROSECOND" => (Of::Micros, 1),
            "MILLISECOND" => (Of::Micros, 1_000),
            "SECOND" => (Of::Micros, 1_000_000),
            "MINUTE" => (Of::Micros, 60_000_000),
            "HOUR" => (Of::Micros, 3_600_000_000),
            "DAY" => (Of::Days, 1),
            "DAYOFYEAR" if function == "timestampadd" => (Of::Days, 1),
            "WEEK" => (Of::Days, 7),
            "MONTH" => (Of::Months, 1),
            "QUARTER" => (Of::Months, 3),
            "YEAR" => (Of::Months, 12),
            _ => {
                return exec_err!(
                    "[INVALID_PARAMETER_VALUE.DATETIME_UNIT] The value of parameter(s) `unit` in \
                     `{function}` is invalid: expects one of the units without quotes YEAR, \
                     QUARTER, MONTH, WEEK, DAY, DAYOFYEAR, HOUR, MINUTE, SECOND, MILLISECOND, \
                     MICROSECOND, but got the string literal '{name}'. SQLSTATE: 22023"
                )
            }
        };
        Ok(Self { of, size })
    }
}

#[derive(Default)]
struct Step {
    months: i64,
    days: i64,
    micros: i64,
}

impl Step {
    /// The months and days are of the local time, and the rest of the instant.
    fn after(&self, micros: i64, zone: Option<&Zone>) -> Option<i64> {
        let mut micros = micros;
        if self.months != 0 || self.days != 0 {
            let time = utc(micros).ok()?;
            let local = zone.map_or(time, |z| z.at(time).local);
            let months = Months::new(self.months.unsigned_abs().try_into().ok()?);
            let local = match self.months < 0 {
                true => local.checked_sub_months(months),
                false => local.checked_add_months(months),
            }?;
            let days = Days::new(self.days.unsigned_abs());
            let local = match self.days < 0 {
                true => local.checked_sub_days(days),
                false => local.checked_add_days(days),
            }?;
            // Near the ends of chrono's range, a zone's offset would not fit.
            local.checked_add_signed(TimeDelta::days(2))?;
            local.checked_sub_signed(TimeDelta::days(2))?;
            let time = zone.map_or(local, |z| z.at_local(local).utc());
            micros = time.and_utc().timestamp_micros();
        }
        micros.checked_add(self.micros)
    }
}

/// Adds a step to each time in the argument at `index`.
fn add(
    call: &Call,
    index: usize,
    step: impl Fn(usize) -> Result<Option<Step>>,
) -> Result<ArrayRef> {
    let times = call.args[index].as_primitive::<TimestampMicrosecondType>();
    let zone = times.timezone().map(|z| Zone::parse(Some(z))).transpose()?;
    let later = (0..call.rows).map(|row| {
        if times.is_null(row) {
            return Ok(None);
        }
        let Some(step) = step(row)? else {
            return Ok(None);
        };
        match step.after(times.value(row), zone.as_ref()) {
            Some(time) => Ok(Some(time)),
            None => datetime_overflow(),
        }
    });
    let later = later.collect::<Result<TimestampMicrosecondArray>>()?;
    Ok(Arc::new(later.with_timezone_opt(times.timezone())))
}

fn datetime_overflow<T>() -> Result<T> {
    exec_err!("[DATETIME_OVERFLOW] Datetime operation overflow. SQLSTATE: 22008")
}

fn interval_overflow<T>() -> Result<T> {
    exec_err!(
        "[INTERVAL_ARITHMETIC_OVERFLOW.WITHOUT_SUGGESTION] Integer overflow while operating with \
         intervals. Try devising appropriate values for the interval parameters. SQLSTATE: 22015"
    )
}

enum Intervals<'a> {
    Micros(&'a DurationMicrosecondArray),
    Months(&'a IntervalYearMonthArray),
}

impl<'a> Intervals<'a> {
    fn of(array: &'a ArrayRef) -> Result<Self> {
        Ok(match array.data_type() {
            DataType::Duration(TimeUnit::Microsecond) => {
                Intervals::Micros(array.as_primitive::<DurationMicrosecondType>())
            }
            DataType::Interval(IntervalUnit::YearMonth) => {
                Intervals::Months(array.as_primitive::<IntervalYearMonthType>())
            }
            other => return exec_err!("{other} is not an interval that has an arithmetic"),
        })
    }

    fn value(&self, row: usize) -> Option<i64> {
        match self {
            Intervals::Micros(a) => a.is_valid(row).then(|| a.value(row)),
            Intervals::Months(a) => a.is_valid(row).then(|| a.value(row).into()),
        }
    }

    /// Makes another interval of each.
    fn map(&self, call: &Call, f: impl Fn(usize, i64) -> Result<Option<i128>>) -> Result<ArrayRef> {
        let values = (0..call.rows).map(|row| match self.value(row) {
            Some(v) => f(row, v),
            None => Ok(None),
        });
        fn fit<T: TryFrom<i128>>(v: Result<Option<i128>>) -> Result<Option<T>> {
            match v?.map(T::try_from) {
                Some(Err(_)) => interval_overflow(),
                Some(Ok(v)) => Ok(Some(v)),
                None => Ok(None),
            }
        }
        Ok(match self {
            Intervals::Micros(_) => Arc::new(
                values
                    .map(fit)
                    .collect::<Result<DurationMicrosecondArray>>()?,
            ),
            Intervals::Months(_) => Arc::new(
                values
                    .map(fit)
                    .collect::<Result<IntervalYearMonthArray>>()?,
            ),
        })
    }
}

/// `a / b`, rounded half away from zero.
fn divide_rounding(a: i256, b: i256) -> Option<i128> {
    let (quotient, remainder) = (a.checked_div(b)?, a.checked_rem(b)?);
    let twice = remainder
        .wrapping_abs()
        .checked_add(remainder.wrapping_abs())?;
    let away = match (
        a.is_negative() == b.is_negative(),
        twice >= b.wrapping_abs(),
    ) {
        (_, false) => i256::ZERO,
        (true, true) => i256::ONE,
        (false, true) => i256::MINUS_ONE,
    };
    quotient.checked_add(away)?.to_i128()
}

/// Multiplies or divides intervals by `BIGINT`s, `DOUBLE`s or decimals.
fn scale(call: &Call, divides: bool) -> Result<ArrayRef> {
    let intervals = Intervals::of(&call.args[0])?;
    let numbers = &call.args[1];
    let by_zero = || {
        exec_err!(
            "[INTERVAL_DIVIDED_BY_ZERO] Division by zero. Use `try_divide` to tolerate divisor \
             being 0 and return NULL instead. SQLSTATE: 22012"
        )
    };
    let exact = |interval: i64, number: i128, scale: u32| {
        let power = i256::from_i128(10).checked_pow(scale);
        let (interval, number) = (i256::from(interval), i256::from_i128(number));
        let value = match (power, divides) {
            (Some(p), true) => interval
                .checked_mul(p)
                .and_then(|i| divide_rounding(i, number)),
            (Some(p), false) => interval
                .checked_mul(number)
                .and_then(|i| divide_rounding(i, p)),
            (None, _) => None,
        };
        match value {
            Some(v) => Ok(Some(v)),
            None => interval_overflow(),
        }
    };
    intervals.map(call, |row, interval| {
        if numbers.is_null(row) {
            return Ok(None);
        }
        match numbers.data_type() {
            DataType::Int64 => match numbers.as_primitive::<Int64Type>().value(row) {
                0 if divides => by_zero(),
                n => exact(interval, n.into(), 0),
            },
            DataType::Decimal128(_, scale) => {
                match numbers.as_primitive::<Decimal128Type>().value(row) {
                    0 if divides => by_zero(),
                    n => exact(interval, n, (*scale).max(0) as u32),
                }
            }
            _ => {
                let n = numbers.as_primitive::<Float64Type>().value(row);
                if divides && n == 0.0 {
                    return by_zero();
                }
                let value = match divides {
                    true => interval as f64 / n,
                    false => interval as f64 * n,
                };
                if !value.is_finite() {
                    return interval_overflow();
                }
                // It rounds half away from zero, and what does not fit fails later.
                Ok(Some(value.round() as i128))
            }
        }
    })
}

pub fn is_interval(t: &DataType) -> bool {
    use DataType::{Duration, Interval};
    matches!(t, Duration(_) | Interval(IntervalUnit::YearMonth))
}

/// Plans arithmetic with intervals that DataFusion does not do, or does differently.
pub fn plan(
    op: &BinaryOperator,
    left: &Expr,
    right: &Expr,
    schema: &DFSchema,
) -> Result<Option<Expr>> {
    let (from, to) = (left.get_type(schema)?, right.get_type(schema)?);
    let in_zone = |t: &DataType| matches!(t, DataType::Timestamp(TimeUnit::Microsecond, Some(_)));
    let is_days = |date: &DataType, interval: &DataType| {
        matches!((date, interval), (DataType::Date32, DataType::Duration(_)))
    };
    let number = |e: &Expr, t: &DataType| {
        Ok(match t {
            DataType::Null => cast(e.clone(), DataType::Int64),
            t if t.is_string() || t.is_floating() => cast(e.clone(), DataType::Float64),
            t if t.is_integer() => cast(e.clone(), DataType::Int64),
            DataType::Decimal128(..) => e.clone(),
            t => {
                return plan_err!(
                    "[DATATYPE_MISMATCH.BINARY_OP_DIFF_TYPES] An interval cannot be multiplied or \
                     divided by {t}. SQLSTATE: 42K09"
                )
            }
        })
    };
    let is_time = |t: &DataType| matches!(t, DataType::Time32(_) | DataType::Time64(_));
    let is_duration = |t: &DataType| matches!(t, DataType::Duration(_));
    Ok(Some(match op {
        BinaryOperator::Plus if is_time(&from) && is_duration(&to) => {
            time_of_day::plus_duration().call(vec![left.clone(), right.clone()])
        }
        BinaryOperator::Plus if is_duration(&from) && is_time(&to) => {
            time_of_day::plus_duration().call(vec![right.clone(), left.clone()])
        }
        BinaryOperator::Minus if is_time(&from) && is_duration(&to) => {
            let back = multiply().call(vec![right.clone(), lit(-1i64)]);
            time_of_day::plus_duration().call(vec![left.clone(), back])
        }
        BinaryOperator::Minus if is_time(&from) && is_time(&to) => {
            time_of_day::minus_time().call(vec![left.clone(), right.clone()])
        }
        BinaryOperator::Multiply if is_interval(&from) => {
            multiply().call(vec![left.clone(), number(right, &to)?])
        }
        BinaryOperator::Multiply if is_interval(&to) => {
            multiply().call(vec![right.clone(), number(left, &from)?])
        }
        BinaryOperator::Divide if is_interval(&from) && !is_interval(&to) => {
            divide().call(vec![left.clone(), number(right, &to)?])
        }
        BinaryOperator::Plus if in_zone(&from) && matches!(to, DataType::Duration(_)) => {
            plus_duration().call(vec![left.clone(), right.clone()])
        }
        BinaryOperator::Plus if in_zone(&to) && matches!(from, DataType::Duration(_)) => {
            plus_duration().call(vec![right.clone(), left.clone()])
        }
        BinaryOperator::Minus if in_zone(&from) && matches!(to, DataType::Duration(_)) => {
            let back = multiply().call(vec![right.clone(), lit(-1i64)]);
            plus_duration().call(vec![left.clone(), back])
        }
        // Those of hours have been made timestamps by `dates_with_hours`.
        BinaryOperator::Plus if is_days(&from, &to) => {
            plus_days().call(vec![left.clone(), right.clone()])
        }
        BinaryOperator::Plus if is_days(&to, &from) => {
            plus_days().call(vec![right.clone(), left.clone()])
        }
        BinaryOperator::Minus if is_days(&from, &to) => {
            let back = multiply().call(vec![right.clone(), lit(-1i64)]);
            plus_days().call(vec![left.clone(), back])
        }
        _ => return Ok(None),
    }))
}
