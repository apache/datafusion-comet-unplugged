// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Spark's functions of the TIME type, which we keep as microseconds since midnight.

use std::sync::Arc;

use datafusion::arrow::array::{
    Array, ArrayRef, AsArray, DurationMicrosecondArray, Int64Array, Time64MicrosecondArray,
};
use datafusion::arrow::compute::{binary, cast};
use datafusion::arrow::datatypes::{
    DataType, DurationMicrosecondType, Time64MicrosecondType, TimeUnit,
};
use datafusion::common::{exec_err, Result};
use datafusion::logical_expr::ScalarUDF;

use crate::time::{size_of, Parser};
use crate::udf::Arg::{Any, Text};
use crate::udf::{function, Call};

const DAY: i64 = 86_400_000_000;

fn time() -> DataType {
    DataType::Time64(TimeUnit::Microsecond)
}

pub fn time_functions() -> Vec<Arc<ScalarUDF>> {
    let times = |_: &[DataType]| Ok(time());
    let long = |_: &[DataType]| Ok(DataType::Int64);
    vec![
        function("to_time", &[Text, Text], 1, times, |call| {
            to_time(call, false)
        }),
        function("try_to_time", &[Text, Text], 1, times, |call| {
            to_time(call, true)
        }),
        function("time_trunc", &[Text, Any], 0, times, truncate),
        function("time_diff", &[Text, Any, Any], 0, long, difference),
        plus_duration(),
        minus_time(),
    ]
}

/// `time + duration`, which fails past midnight.
pub fn plus_duration() -> Arc<ScalarUDF> {
    function(
        "time_plus_duration",
        &[Any, Any],
        0,
        |_| Ok(time()),
        |call| {
            let times = times(&call.args[0])?;
            let durations = cast(&call.args[1], &DataType::Duration(TimeUnit::Microsecond))?;
            let durations = durations.as_primitive::<DurationMicrosecondType>();
            let later = (0..call.rows).map(|row| {
                if times.is_null(row) || durations.is_null(row) {
                    return Ok(None);
                }
                match times.value(row).checked_add(durations.value(row)) {
                    Some(later) if (0..DAY).contains(&later) => Ok(Some(later)),
                    _ => exec_err!(
                    "[DATETIME_OVERFLOW] Datetime operation overflow: add an interval to the time \
                     value. SQLSTATE: 22008"
                ),
                }
            });
            Ok(Arc::new(later.collect::<Result<Time64MicrosecondArray>>()?))
        },
    )
}

/// `time - time`, a duration.
pub fn minus_time() -> Arc<ScalarUDF> {
    let duration = |_: &[DataType]| Ok(DataType::Duration(TimeUnit::Microsecond));
    function("time_minus_time", &[Any, Any], 0, duration, |call| {
        let (a, b) = (times(&call.args[0])?, times(&call.args[1])?);
        let difference: DurationMicrosecondArray = binary(&a, &b, |a, b| a - b)?;
        Ok(Arc::new(difference))
    })
}

/// A column of times, in microseconds.
fn times(array: &ArrayRef) -> Result<Time64MicrosecondArray> {
    Ok(cast(array, &time())?
        .as_primitive::<Time64MicrosecondType>()
        .clone())
}

/// Spark's `stringToTime`: `[T]h:m[:s[.fraction]]`, with an optional AM or PM.
pub(crate) fn parse_time(text: &str) -> Option<i64> {
    let text = text.trim_end();
    let upper = text.to_ascii_uppercase();
    let (text, pm) = match () {
        _ if text.chars().count() > 2 && upper.ends_with("AM") => {
            (&text[..text.len() - 2], Some(false))
        }
        _ if text.chars().count() > 2 && upper.ends_with("PM") => {
            (&text[..text.len() - 2], Some(true))
        }
        _ => (text, None),
    };
    let text = text.trim();
    let (text, t) = match text.strip_prefix('T') {
        Some(rest) => (rest, true),
        None => (text, false),
    };
    if !t && !text.contains(':') {
        return None;
    }
    let mut parts = text.splitn(3, ':');
    let part = |p: Option<&str>| -> Option<i64> {
        match p {
            None => Some(0),
            Some(p) if (1..=2).contains(&p.len()) && p.bytes().all(|b| b.is_ascii_digit()) => {
                p.parse().ok()
            }
            Some(_) => None,
        }
    };
    let hour = part(parts.next())?;
    let minute = part(parts.next())?;
    let (second, micros) = match parts.next() {
        None => (0, 0),
        Some(rest) => {
            let (second, fraction) = rest.split_once('.').unwrap_or((rest, ""));
            if !fraction.bytes().all(|b| b.is_ascii_digit()) {
                return None;
            }
            let digits = &fraction[..fraction.len().min(6)];
            (
                part(Some(second))?,
                format!("{digits:0<6}").parse::<i64>().ok()?,
            )
        }
    };
    let hour = match pm {
        None if hour < 24 => hour,
        Some(pm) if (1..=12).contains(&hour) => hour % 12 + if pm { 12 } else { 0 },
        _ => return None,
    };
    if minute > 59 || second > 59 {
        return None;
    }
    Some(((hour * 60 + minute) * 60 + second) * 1_000_000 + micros)
}

fn to_time(call: &Call, tolerant: bool) -> Result<ArrayRef> {
    let texts = call.args[0].as_string::<i32>();
    let patterns = call.args.get(1).map(|p| p.as_string::<i32>());
    let mut parser = Parser::default();
    let parse = |row: usize| {
        if call.any_null(row) {
            return Ok(None);
        }
        let text = texts.value(row);
        let parsed = match patterns {
            None => parse_time(text),
            Some(patterns) => {
                let pattern = patterns.value(row);
                let parsed = match parser.parse(text, pattern) {
                    Ok(parsed) => parsed,
                    Err(_) if tolerant => None,
                    Err(e) => return Err(e),
                };
                parsed.map(|(local, _)| {
                    let since = local.time() - chrono::NaiveTime::MIN;
                    since.num_microseconds().unwrap_or_default()
                })
            }
        };
        match parsed {
            Some(micros) => Ok(Some(micros)),
            None if tolerant => Ok(None),
            None => exec_err!(
                "[CANNOT_PARSE_TIME] The input string '{text}' cannot be parsed to a TIME value \
                 because it does not match to the datetime format '{}'. SQLSTATE: 22010",
                patterns.map_or("HH:mm:ss.SSSSSS", |p| p.value(row))
            ),
        }
    };
    let times = (0..call.rows).map(parse);
    Ok(Arc::new(times.collect::<Result<Time64MicrosecondArray>>()?))
}

fn unit_size(function: &str, unit: &str) -> Result<i64> {
    match size_of(&unit.to_ascii_uppercase()) {
        Some(size) => Ok(size),
        None => exec_err!(
            "[INVALID_PARAMETER_VALUE.TIME_UNIT] The value of parameter(s) `unit` in `{function}` \
             is invalid: expects one of the units 'HOUR', 'MINUTE', 'SECOND', 'MILLISECOND', \
             'MICROSECOND', but got '{unit}'. SQLSTATE: 22023"
        ),
    }
}

/// `time_trunc(unit, time)`
fn truncate(call: &Call) -> Result<ArrayRef> {
    let units = call.args[0].as_string::<i32>();
    let times = times(&call.args[1])?;
    let starts = (0..call.rows).map(|row| {
        if call.any_null(row) {
            return Ok(None);
        }
        let size = unit_size("time_trunc", units.value(row))?;
        Ok(Some(times.value(row) / size * size))
    });
    Ok(Arc::new(
        starts.collect::<Result<Time64MicrosecondArray>>()?,
    ))
}

/// `time_diff(unit, start, end)`: the whole units from `start` to `end`.
fn difference(call: &Call) -> Result<ArrayRef> {
    let units = call.args[0].as_string::<i32>();
    let (starts, ends) = (times(&call.args[1])?, times(&call.args[2])?);
    let differences = (0..call.rows).map(|row| {
        if units.is_null(row) || starts.is_null(row) || ends.is_null(row) {
            return Ok(None);
        }
        let size = unit_size("time_diff", units.value(row))?;
        Ok(Some((ends.value(row) - starts.value(row)) / size))
    });
    Ok(Arc::new(differences.collect::<Result<Int64Array>>()?))
}
