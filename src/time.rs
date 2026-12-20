// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Spark's functions that make dates and times: from text, from numbers, and from their parts.
//!
//! [`crate::expand`] plans most of them. A function here that returns a `TIMESTAMP` returns it in
//! UTC, because its type cannot depend on the session's time zone, and the expression that it is
//! planned as casts it to that of the session.

use std::sync::{Arc, LazyLock};

use chrono::{Datelike, Days, Months, NaiveDate, NaiveDateTime, NaiveTime, TimeDelta};
use datafusion::arrow::array::{
    Array, ArrayBuilder, ArrayRef, AsArray, Date32Array, Decimal128Array, Float64Builder,
    Int64Array, Int64Builder, IntervalYearMonthArray, ListBuilder, PrimitiveBuilder,
    Time64MicrosecondArray, TimestampMicrosecondArray, TimestampMicrosecondBuilder,
};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{
    ArrowPrimitiveType, DataType, Date32Type, Decimal128Type, Field, Float64Type, Int16Type,
    Int32Type, Int64Type, Int8Type, IntervalMonthDayNanoType, IntervalUnit, Time64MicrosecondType,
    TimeUnit, TimestampMicrosecondType,
};
use datafusion::arrow::temporal_conversions::date32_to_datetime;
use datafusion::common::{exec_err, not_impl_err, plan_err, DataFusionError, Result};
use datafusion::logical_expr::{
    ColumnarValue, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, Volatility,
};

use crate::datetime::{unrecognized_pattern, utc, Item, Pattern, Zone, MONTHS};
use crate::udf::Arg::{self, Any, Boolean, Decimal, Int, Text, Time};
use crate::udf::{function, Call};

const MICROS: i64 = 1_000_000;

fn in_utc() -> DataType {
    DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()))
}

fn local() -> DataType {
    DataType::Timestamp(TimeUnit::Microsecond, None)
}

fn days_type(given: &[DataType]) -> Result<DataType> {
    match &given[0] {
        DataType::Date32 | DataType::Null => Ok(DataType::Int32),
        given => unexpected_input("DATE", given),
    }
}

fn units_type(given: &[DataType]) -> Result<DataType> {
    match &given[0] {
        DataType::Timestamp(_, Some(_)) | DataType::Null => Ok(DataType::Int64),
        given => unexpected_input("TIMESTAMP", given),
    }
}

fn unexpected_input<T>(expected: &str, given: &DataType) -> Result<T> {
    plan_err!(
        "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] The first parameter requires the \"{expected}\" \
         type, however it has the type {given}. SQLSTATE: 42K09"
    )
}

macro_rules! functions {
    ($($(#[$doc:meta])* $name:ident = $function:expr;)*) => {
        $($(#[$doc])* pub fn $name() -> Arc<ScalarUDF> {
            static FUNCTION: LazyLock<Arc<ScalarUDF>> = LazyLock::new(|| $function);
            Arc::clone(&FUNCTION)
        })*

        /// The functions of this module.
        pub fn time_functions() -> Vec<Arc<ScalarUDF>> {
            let mut all = vec![$($name()),*];
            all.extend([parse(false), parse(true), make(false), make(true)]);
            all.extend(named_functions());
            all
        }
    };
}

functions! {
    timestamp_seconds = function("spark_timestamp_seconds", &[Any], 0, number_type, from_seconds);
    timestamp_millis = function("spark_timestamp_millis", &[Any], 0, integer_type, |call| {
        from_integers(call, 1000)
    });
    timestamp_micros = function("spark_timestamp_micros", &[Any], 0, integer_type, |call| {
        from_integers(call, 1)
    });
    unix_timestamp = function(
        "spark_unix_timestamp",
        &[Time, Text],
        1,
        |_| Ok(DataType::Int64),
        |call| {
            let times = parse_times(call, !call.ansi)?;
            let seconds = times.iter().map(|t| t.map(|t| t.div_euclid(MICROS)));
            Ok(Arc::new(seconds.collect::<Int64Array>()))
        },
    );
    // datafusion-spark's functions of these names have no implementation, and become a call of
    // DataFusion's `date_trunc` or a cast when a plan is optimized. An executor finds a function by
    // its name, so it takes the call for one of datafusion-spark's. The scheduler analyzes the plan
    // again, and takes the cast for Spark's, which is in seconds.
    date_trunc = function("date_trunc", &[Text, Any], 0, |args| Ok(args[1].clone()), truncate);
    trunc = function("trunc", &[Any, Text], 0, |_| Ok(DataType::Date32), truncate_dates);
    time_trunc = function("time_trunc", &[Text, Any], 0, |args| Ok(args[1].clone()), |call| {
        truncate_times(call)
    });
    unix_date = function("unix_date", &[Any], 0, days_type, |call| {
        Ok(cast(&call.args[0], &DataType::Int32)?)
    });
    unix_seconds = function("unix_seconds", &[Any], 0, units_type, |call| since_epoch(call, MICROS));
    unix_millis = function("unix_millis", &[Any], 0, units_type, |call| since_epoch(call, 1_000));
    unix_micros = function("unix_micros", &[Any], 0, units_type, |call| since_epoch(call, 1));
    convert_timezone = function(
        "spark_convert_timezone",
        &[Text, Text, Time],
        0,
        |_| Ok(local()),
        change_zone,
    );
    /// The seconds of a minute, with the fraction, as `date_part('SECOND', time)` returns them.
    seconds = function(
        "spark_seconds",
        &[Time],
        0,
        |_| Ok(DataType::Decimal128(8, 6)),
        |call| {
            let zone = Zone::parse(call.zone)?;
            let values = (0..call.rows).map(|row| {
                let Some(time) = instant(&call.args[0], row, &zone, false)? else {
                    return Ok(None);
                };
                // The offsets of time zones are of whole minutes, except for those of long ago.
                let local = zone.at(utc(time)?).local;
                let micros = local.and_utc().timestamp_micros();
                Ok(Some(micros.rem_euclid(60 * MICROS) as i128))
            });
            let values = values.collect::<Result<Decimal128Array>>()?;
            Ok(Arc::new(values.with_precision_and_scale(8, 6)?))
        },
    );
}

/// `to_timestamp`, or `try_to_timestamp`, which returns NULL for what it cannot parse.
pub fn parse(tolerant: bool) -> Arc<ScalarUDF> {
    fn parse(call: &Call, tolerant: bool) -> Result<ArrayRef> {
        Ok(Arc::new(parse_times(call, tolerant)?.with_timezone("UTC")))
    }
    if tolerant {
        function(
            "spark_try_to_timestamp",
            &[Time, Text],
            1,
            |_| Ok(in_utc()),
            |call| parse(call, true),
        )
    } else {
        function(
            "spark_to_timestamp",
            &[Time, Text],
            1,
            |_| Ok(in_utc()),
            |call| parse(call, !call.ansi),
        )
    }
}

/// The year, month, day, hour, minute and second, and a time zone.
const PARTS: &[Arg] = &[Int, Int, Int, Int, Int, Decimal(16, 6), Text];

/// `make_timestamp`, or `try_make_timestamp`, which returns NULL for a time that does not exist.
pub fn make(tolerant: bool) -> Arc<ScalarUDF> {
    if tolerant {
        function(
            "spark_try_make_timestamp",
            PARTS,
            1,
            |_| Ok(in_utc()),
            |call| from_parts(call, true, true),
        )
    } else {
        function(
            "spark_make_timestamp",
            PARTS,
            1,
            |_| Ok(in_utc()),
            |call| from_parts(call, !call.ansi, true),
        )
    }
}

/// The functions that calls name as they are.
fn named_functions() -> Vec<Arc<ScalarUDF>> {
    let local = |_: &[DataType]| Ok(local());
    let date = |_: &[DataType]| Ok(DataType::Date32);
    let parts = &PARTS[..6];
    vec![
        function("to_timestamp_ntz", &[Time, Text], 1, local, |call| {
            to_local(call, !call.ansi)
        }),
        function("make_timestamp_ntz", parts, 0, local, |call| {
            from_parts(call, !call.ansi, false)
        }),
        function("try_make_timestamp_ntz", parts, 0, local, |call| {
            from_parts(call, true, false)
        }),
        function("to_date", &[Time, Text], 1, date, |call| {
            to_date(call, !call.ansi)
        }),
        function("try_to_date", &[Time, Text], 1, date, |call| {
            to_date(call, true)
        }),
        function(
            "months_between",
            &[Time, Time, Boolean],
            1,
            |_| Ok(DataType::Float64),
            months_between,
        ),
        function(
            "make_ym_interval",
            &[Int, Int],
            2,
            |_| Ok(DataType::Interval(IntervalUnit::YearMonth)),
            make_ym_interval,
        ),
        Arc::new(ScalarUDF::new_from_impl(Sequence {
            signature: Signature::user_defined(Volatility::Immutable),
        })),
    ]
}

fn number_type(args: &[DataType]) -> Result<DataType> {
    match &args[0] {
        t if t.is_numeric() || t.is_null() => Ok(in_utc()),
        other => plan_err!(
            "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] expected a number, not {other}. SQLSTATE: \
             42K09"
        ),
    }
}

fn integer_type(args: &[DataType]) -> Result<DataType> {
    match &args[0] {
        t if t.is_integer() || t.is_null() => Ok(in_utc()),
        other => plan_err!(
            "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] expected an integer, not {other}. SQLSTATE: \
             42K09"
        ),
    }
}

fn long_overflow() -> DataFusionError {
    DataFusionError::Execution("[ARITHMETIC_OVERFLOW] long overflow. SQLSTATE: 22003".into())
}

fn from_integers(call: &Call, unit: i64) -> Result<ArrayRef> {
    let numbers = cast(&call.args[0], &DataType::Int64)?;
    let times = numbers.as_primitive::<Int64Type>().iter();
    let times = times.map(|n| {
        n.map(|n| n.checked_mul(unit).ok_or_else(long_overflow))
            .transpose()
    });
    let times = times.collect::<Result<TimestampMicrosecondArray>>()?;
    Ok(Arc::new(times.with_timezone("UTC")))
}

/// Fractions of a microsecond are an error in a decimal, and dropped from a double.
fn from_seconds(call: &Call) -> Result<ArrayRef> {
    let times: TimestampMicrosecondArray = match call.args[0].data_type() {
        DataType::Decimal128(_, scale) => {
            let scale = *scale;
            let numbers = call.args[0].as_primitive::<Decimal128Type>().iter();
            let micros = |n: i128| {
                let exact = if scale <= 6 {
                    n.checked_mul(10i128.pow((6 - scale) as u32))
                } else {
                    let unit = 10i128.pow((scale - 6) as u32);
                    if n % unit != 0 {
                        return exec_err!("Rounding necessary");
                    }
                    Some(n / unit)
                };
                let exact = exact.and_then(|n| i64::try_from(n).ok());
                exact.ok_or_else(long_overflow)
            };
            numbers
                .map(|n| n.map(micros).transpose())
                .collect::<Result<_>>()?
        }
        DataType::Float16 | DataType::Float32 | DataType::Float64 => {
            let numbers = cast(&call.args[0], &DataType::Float64)?;
            let numbers = numbers.as_primitive::<Float64Type>().iter();
            let micros = |n: f64| n.is_finite().then_some((n * MICROS as f64) as i64);
            numbers.map(|n| n.and_then(micros)).collect()
        }
        _ => return from_integers(call, MICROS),
    };
    Ok(Arc::new(times.with_timezone("UTC")))
}

/// Takes a number of `least` to `most` digits from the start of `text`.
fn take_digits(text: &mut &str, least: usize, most: usize) -> Option<i64> {
    let digits = text
        .bytes()
        .take(most)
        .take_while(u8::is_ascii_digit)
        .count();
    if digits < least {
        return None;
    }
    let (number, rest) = text.split_at(digits);
    *text = rest;
    number.parse().ok()
}

fn take_prefix(text: &mut &str, prefix: &str) -> Option<()> {
    let start = text.get(..prefix.len())?;
    start
        .eq_ignore_ascii_case(prefix)
        .then(|| *text = &text[prefix.len()..])
}

/// The offset or the region that `text` names, such as `+01:00`, `Z`, `GMT+1` and `Asia/Tokyo`.
fn parse_zone(text: &str) -> Option<String> {
    let text = text.trim();
    let mut rest = text;
    if text.eq_ignore_ascii_case("z") {
        return Some("UTC".into());
    }
    for prefix in ["UTC", "GMT", "UT"] {
        if take_prefix(&mut rest, prefix).is_some() {
            if rest.is_empty() {
                return Some("UTC".into());
            }
            break;
        }
    }
    let sign = match rest.chars().next() {
        Some(sign @ ('+' | '-')) => sign,
        _ => {
            return text
                .parse::<chrono_tz::Tz>()
                .ok()
                .map(|z| z.name().to_string())
        }
    };
    rest = &rest[1..];
    let hours = take_digits(&mut rest, 1, 2)?;
    let mut parts = [0, 0];
    for part in &mut parts {
        if rest.is_empty() {
            break;
        }
        let colon = take_prefix(&mut rest, ":").is_some();
        *part = take_digits(&mut rest, if colon { 1 } else { 2 }, 2)?;
    }
    let [minutes, seconds] = parts;
    let in_range = hours * 3600 + minutes * 60 + seconds <= 18 * 3600 && minutes < 60;
    (rest.is_empty() && in_range).then(|| format!("{sign}{hours:02}:{minutes:02}:{seconds:02}"))
}

fn zone_of(id: &str) -> Result<Zone<'_>> {
    Zone::parse(Some(id))
}

/// A date and time in text, and the time zone, if the text has one.
pub(crate) type Parsed = (NaiveDateTime, Option<String>);

/// Parses what Spark casts to a timestamp: `yyyy[-[M]M[-[d]d[( |T)[h]h:[m]m[:[s]s[.f..]][zone]]]]`.
fn parse_text(text: &str) -> Option<Parsed> {
    let mut text = text.trim_matches(|c: char| c.is_ascii_whitespace() || c.is_ascii_control());
    let negative = take_prefix(&mut text, "-").is_some();
    if !negative {
        let _ = take_prefix(&mut text, "+");
    }
    let year = take_digits(&mut text, 4, 6)?;
    let year = if negative { -year } else { year } as i32;
    let mut date = [1, 1];
    for part in &mut date {
        if text.is_empty() {
            break;
        }
        take_prefix(&mut text, "-")?;
        *part = take_digits(&mut text, 1, 2)?;
    }
    let date = NaiveDate::from_ymd_opt(year, date[0] as u32, date[1] as u32)?;
    if text.is_empty() {
        return Some((date.into(), None));
    }
    if !text.starts_with([' ', 'T']) {
        return None;
    }
    text = &text[1..];
    let hour = take_digits(&mut text, 1, 2)?;
    let mut rest = [0, 0];
    for part in &mut rest {
        if take_prefix(&mut text, ":").is_none() {
            break;
        }
        *part = take_digits(&mut text, 1, 2)?;
    }
    let mut micros = 0;
    if take_prefix(&mut text, ".").is_some() {
        let digits = text.bytes().take_while(u8::is_ascii_digit).count();
        // Digits after the sixth are dropped.
        micros = format!("{:0<6}", &text[..digits.min(6)]).parse().ok()?;
        text = &text[digits..];
    }
    let [minute, second] = rest;
    let time = NaiveTime::from_hms_micro_opt(hour as u32, minute as u32, second as u32, micros)?;
    let zone = if text.trim().is_empty() {
        None
    } else {
        Some(parse_zone(text)?)
    };
    Some((date.and_time(time), zone))
}

/// Parses what Spark casts to a date, which may have anything after the day.
fn parse_date(text: &str) -> Option<NaiveDate> {
    let text = text.trim_matches(|c: char| c.is_ascii_whitespace() || c.is_ascii_control());
    parse_text(text.split([' ', 'T']).next()?).map(|(t, _)| t.date())
}

/// What a pattern has read from a text.
#[derive(Debug, Default, Clone)]
struct Fields {
    year: Option<i64>,
    before_christ: bool,
    month: Option<i64>,
    day: Option<i64>,
    day_of_year: Option<i64>,
    hour: Option<i64>,
    hour_of_half: Option<i64>,
    afternoon: bool,
    minute: i64,
    second: i64,
    nanos: u32,
    zone: Option<String>,
}

/// The least and most digits of a field, if it is a number.
fn width(letter: char, count: usize) -> Option<(usize, usize)> {
    match letter {
        'y' if count == 2 => Some((2, 2)),
        'y' => Some((count, 10)),
        'M' | 'L' if count > 2 => None,
        'D' if count == 3 => Some((3, 3)),
        'D' => Some((count, 3)),
        'M' | 'L' | 'd' | 'H' | 'h' | 'k' | 'K' | 'm' | 's' if count == 1 => Some((1, 10)),
        'M' | 'L' | 'd' | 'H' | 'h' | 'k' | 'K' | 'm' | 's' => Some((2, 2)),
        _ => None,
    }
}

impl Fields {
    /// Reads `text` by the items of a pattern, and returns what is left of it.
    fn read<'t>(&mut self, items: &[Item], mut text: &'t str) -> Option<&'t str> {
        let mut i = 0;
        while let Some(item) = items.get(i) {
            i += 1;
            match item {
                Item::Literal(literal) => take_prefix(&mut text, literal)?,
                Item::Optional(false) => {}
                Item::Optional(true) => {
                    let mut depth = 1;
                    let mut end = i;
                    while depth > 0 && end < items.len() {
                        match items[end] {
                            Item::Optional(true) => depth += 1,
                            Item::Optional(false) => depth -= 1,
                            _ => {}
                        }
                        end += 1;
                    }
                    let mut with = self.clone();
                    if let Some(rest) = with.read(&items[i..end], text) {
                        *self = with;
                        text = rest;
                    }
                    i = end;
                }
                Item::Field(letter, count) => {
                    // A number leaves the digits that numbers right after it need.
                    let reserved = items[i..].iter().map_while(|next| match next {
                        Item::Field(l, n) => width(*l, *n).filter(|(a, b)| a == b).map(|w| w.0),
                        _ => None,
                    });
                    let reserved = reserved.sum();
                    self.field(*letter, *count, reserved, &mut text)?;
                }
            }
        }
        Some(text)
    }

    fn field(
        &mut self,
        letter: char,
        count: usize,
        reserved: usize,
        text: &mut &str,
    ) -> Option<()> {
        if let Some((least, most)) = width(letter, count) {
            let mut sign = 1;
            let mut plus = false;
            if letter == 'y' && count != 2 {
                if take_prefix(text, "-").is_some() {
                    sign = -1;
                } else if count > 3 {
                    plus = take_prefix(text, "+").is_some();
                }
            }
            let digits = text.bytes().take_while(u8::is_ascii_digit).count();
            let most = if least == most {
                most
            } else {
                most.min(digits.saturating_sub(reserved)).max(least)
            };
            let before = text.len();
            let n = take_digits(text, least, most)?;
            // A year with more digits than the pattern has needs a sign.
            if letter == 'y' && count > 3 && sign > 0 && plus != (before - text.len() > count) {
                return None;
            }
            let within = |low, high| (low..=high).contains(&n).then_some(n);
            match letter {
                'y' if count == 2 => self.year = Some(2000 + n),
                'y' => self.year = Some(sign * n),
                'M' | 'L' => self.month = Some(n),
                'd' => self.day = Some(n),
                'D' => self.day_of_year = Some(n),
                'H' => self.hour = Some(within(0, 23)?),
                'k' => self.hour = Some(within(1, 24)? % 24),
                'h' => self.hour_of_half = Some(within(1, 12)? % 12),
                'K' => self.hour_of_half = Some(within(0, 11)?),
                'm' => self.minute = within(0, 59)?,
                _ => self.second = within(0, 59)?,
            }
            return Some(());
        }
        match letter {
            'M' | 'L' => {
                let name = |i: &usize| {
                    if count == 3 {
                        &MONTHS[*i][..3]
                    } else {
                        MONTHS[*i]
                    }
                };
                let month = (0..12).find(|i| take_prefix(text, name(i)).is_some())?;
                self.month = Some(month as i64 + 1);
            }
            'a' => {
                self.afternoon = take_prefix(text, "PM").is_some();
                if !self.afternoon {
                    take_prefix(text, "AM")?;
                }
            }
            'G' => {
                let names = if count == 4 {
                    ["Before Christ", "Anno Domini"]
                } else {
                    ["BC", "AD"]
                };
                self.before_christ = take_prefix(text, names[0]).is_some();
                if !self.before_christ {
                    take_prefix(text, names[1])?;
                }
            }
            'S' => {
                let digits = text
                    .bytes()
                    .take(count)
                    .take_while(u8::is_ascii_digit)
                    .count();
                if digits == 0 {
                    return None;
                }
                self.nanos = format!("{:0<9}", &text[..digits]).parse().ok()?;
                *text = &text[digits..];
            }
            _ => {
                let in_zone = |c: char| c.is_ascii_alphanumeric() || "+-:/_".contains(c);
                let end = text.find(|c| !in_zone(c)).unwrap_or(text.len());
                let (zone, rest) = text.split_at(end);
                let is_offset = zone.starts_with(['+', '-']);
                let allowed = match letter {
                    'X' => is_offset || zone == "Z",
                    'x' => is_offset,
                    'Z' => is_offset || (count == 5 && zone == "Z") || count == 4,
                    'O' => zone.starts_with("GMT"),
                    _ => true,
                };
                if !allowed {
                    return None;
                }
                self.zone = Some(parse_zone(zone)?);
                *text = rest;
            }
        }
        Some(())
    }

    fn resolve(self) -> Option<Parsed> {
        let mut year = self.year.unwrap_or(1970);
        if self.before_christ {
            year = 1 - year;
        }
        let year = i32::try_from(year).ok()?;
        let date = match self.day_of_year {
            Some(day) => NaiveDate::from_yo_opt(year, day.try_into().ok()?)?,
            None => {
                let (month, day) = (self.month.unwrap_or(1), self.day.unwrap_or(1));
                NaiveDate::from_ymd_opt(year, month.try_into().ok()?, day.try_into().ok()?)?
            }
        };
        let half = if self.afternoon { 12 } else { 0 };
        let hour = match self.hour {
            Some(hour) => hour,
            None => self.hour_of_half.unwrap_or(0) + half,
        };
        let (minute, second) = (self.minute as u32, self.second as u32);
        let micros = self.nanos / 1000;
        let time = NaiveTime::from_hms_micro_opt(hour as u32, minute, second, micros)?;
        Some((date.and_time(time), self.zone))
    }
}

/// Parses texts with the pattern in the same row, which most of the time is that of the row before.
#[derive(Default)]
pub(crate) struct Parser(Option<(String, Pattern)>);

impl Parser {
    pub fn parse(&mut self, text: &str, pattern: &str) -> Result<Option<Parsed>> {
        if self.0.as_ref().is_none_or(|(p, _)| p != pattern) {
            let parsed = Pattern::parse(pattern)?;
            let only_formats = |i: &Item| matches!(i, Item::Field('E' | 'F' | 'Q' | 'q', _));
            if parsed.items.iter().any(only_formats) {
                return unrecognized_pattern(pattern);
            }
            self.0 = Some((pattern.to_string(), parsed));
        }
        let items = &self.0.as_ref().expect("just parsed").1.items;
        let mut fields = Fields::default();
        let rest = fields.read(items, text);
        Ok(rest.filter(|r| r.is_empty()).and_then(|_| fields.resolve()))
    }
}

fn cannot_parse<T>(text: &str) -> Result<T> {
    exec_err!(
        "[CANNOT_PARSE_TIMESTAMP] Text '{text}' could not be parsed. Use `try_to_timestamp` to \
         tolerate invalid input string and return NULL instead. SQLSTATE: 22007"
    )
}

pub(crate) fn micros_of(time: NaiveDateTime) -> i64 {
    time.and_utc().timestamp_micros()
}

fn date_time(days: i32) -> Result<NaiveDateTime> {
    date32_to_datetime(days)
        .ok_or_else(|| DataFusionError::Execution(format!("date {days} is out of range")))
}

/// The microseconds since 1970 of the date, time or text in a row, in `zone` unless it has its own.
fn instant(times: &ArrayRef, row: usize, zone: &Zone, tolerant: bool) -> Result<Option<i64>> {
    if times.is_null(row) {
        return Ok(None);
    }
    let local = match times.data_type() {
        DataType::Utf8 => {
            let text = times.as_string::<i32>().value(row);
            return match parse_text(text) {
                Some(parsed) => Ok(Some(in_zone(parsed, zone)?)),
                None if tolerant => Ok(None),
                None => cannot_parse(text),
            };
        }
        DataType::Date32 => date_time(times.as_primitive::<Date32Type>().value(row))?,
        DataType::Timestamp(_, zone) => {
            let micros = times.as_primitive::<TimestampMicrosecondType>().value(row);
            if zone.is_some() {
                return Ok(Some(micros));
            }
            utc(micros)?
        }
        other => return exec_err!("expected a date or time, got {other}"),
    };
    Ok(Some(micros_of(zone.at_local(local).utc())))
}

pub(crate) fn in_zone((local, own): Parsed, zone: &Zone) -> Result<i64> {
    Ok(micros_of(match own {
        Some(own) => zone_of(&own)?.at_local(local).utc(),
        None => zone.at_local(local).utc(),
    }))
}

/// The instants of the first argument, which the second, if there is one, has the patterns of.
fn parse_times(call: &Call, tolerant: bool) -> Result<TimestampMicrosecondArray> {
    let zone = Zone::parse(call.zone)?;
    let times = &call.args[0];
    let mut parser = Parser::default();
    let parse = |row| {
        if call.any_null(row) {
            return Ok(None);
        }
        let (DataType::Utf8, Some(patterns)) = (times.data_type(), call.args.get(1)) else {
            return instant(times, row, &zone, tolerant);
        };
        let text = times.as_string::<i32>().value(row);
        match parser.parse(text, patterns.as_string::<i32>().value(row))? {
            Some(parsed) => Ok(Some(in_zone(parsed, &zone)?)),
            None if tolerant => Ok(None),
            None => cannot_parse(text),
        }
    };
    (0..call.rows).map(parse).collect()
}

/// `to_timestamp_ntz`, which ignores the time zone of a text.
fn to_local(call: &Call, tolerant: bool) -> Result<ArrayRef> {
    let times = &call.args[0];
    if times.data_type() != &DataType::Utf8 {
        return Ok(cast(times, call.return_type)?);
    }
    let mut parser = Parser::default();
    let parse = |row| {
        if call.any_null(row) {
            return Ok(None);
        }
        let text = times.as_string::<i32>().value(row);
        let parsed = match call.args.get(1) {
            Some(patterns) => parser.parse(text, patterns.as_string::<i32>().value(row))?,
            None => parse_text(text),
        };
        match parsed {
            Some((local, _)) => Ok(Some(micros_of(local))),
            None if tolerant => Ok(None),
            None => cannot_parse(text),
        }
    };
    let times = (0..call.rows).map(parse);
    Ok(Arc::new(
        times.collect::<Result<TimestampMicrosecondArray>>()?,
    ))
}

fn to_date(call: &Call, tolerant: bool) -> Result<ArrayRef> {
    let times = &call.args[0];
    let zone = Zone::parse(call.zone)?;
    let mut parser = Parser::default();
    let days = |date: NaiveDate| Date32Type::from_naive_date(date);
    let parse = |row| {
        if call.any_null(row) {
            return Ok(None);
        }
        if times.data_type() != &DataType::Utf8 {
            let time = instant(times, row, &zone, tolerant)?;
            let local = |t| Ok(days(zone.at(utc(t)?).local.date()));
            return time.map(local).transpose();
        }
        let text = times.as_string::<i32>().value(row);
        let date = match call.args.get(1) {
            Some(patterns) => {
                let parsed = parser.parse(text, patterns.as_string::<i32>().value(row))?;
                // The date of a text with a time zone is the one at that time in the session's.
                let local =
                    |p| Ok::<_, DataFusionError>(zone.at(utc(in_zone(p, &zone)?)?).local.date());
                parsed.map(local).transpose()?
            }
            None => parse_date(text),
        };
        match date {
            Some(date) => Ok(Some(days(date))),
            None if tolerant => Ok(None),
            None if call.args.len() == 1 => exec_err!(
                "[CAST_INVALID_INPUT] The value '{text}' of the type \"STRING\" cannot be cast to \
                 \"DATE\" because it is malformed. SQLSTATE: 22018"
            ),
            None => cannot_parse(text),
        }
    };
    Ok(Arc::new(
        (0..call.rows).map(parse).collect::<Result<Date32Array>>()?,
    ))
}

/// `make_timestamp(year, month, day, hour, minute, second[, zone])`.
fn from_parts(call: &Call, tolerant: bool, zoned: bool) -> Result<ArrayRef> {
    let zone = if zoned {
        Zone::parse(call.zone)?
    } else {
        zone_of("UTC")?
    };
    let part = |i: usize, row| call.args[i].as_primitive::<Int32Type>().value(row);
    let make = |row| {
        if call.any_null(row) {
            return Ok(None);
        }
        let micros = call.args[5].as_primitive::<Decimal128Type>().value(row) as i64;
        let (second, fraction) = (micros.div_euclid(MICROS), micros.rem_euclid(MICROS));
        // 60 seconds are the next minute, if they have no fraction.
        let next = second == 60 && fraction == 0;
        let second = if next { 0 } else { second };
        let unsigned = |n: i32| u32::try_from(n).ok();
        let local = || {
            let date = NaiveDate::from_ymd_opt(
                part(0, row),
                unsigned(part(1, row))?,
                unsigned(part(2, row))?,
            )?;
            let local = date.and_hms_micro_opt(
                unsigned(part(3, row))?,
                unsigned(part(4, row))?,
                u32::try_from(second).ok()?,
                fraction as u32,
            )?;
            Some(local + TimeDelta::minutes(next as i64))
        };
        let Some(local) = local() else {
            if tolerant {
                return Ok(None);
            }
            return exec_err!(
                "[DATETIME_FIELD_OUT_OF_BOUNDS.WITH_SUGGESTION] {:04}-{:02}-{:02} \
                 {:02}:{:02}:{second} is not a date and time. If necessary set \
                 \"spark.sql.ansi.enabled\" to \"false\" to bypass this error. SQLSTATE: 22023",
                part(0, row),
                part(1, row),
                part(2, row),
                part(3, row),
                part(4, row)
            );
        };
        let own = match call.args.get(6) {
            Some(zones) => Some(named_zone(zones.as_string::<i32>().value(row))?),
            None => None,
        };
        Ok(Some(in_zone((local, own), &zone)?))
    };
    let times = (0..call.rows)
        .map(make)
        .collect::<Result<TimestampMicrosecondArray>>()?;
    Ok(Arc::new(times.with_timezone_opt(zoned.then_some("UTC"))))
}

fn named_zone(id: &str) -> Result<String> {
    match parse_zone(id) {
        Some(zone) => Ok(zone),
        None => exec_err!("[INVALID_TIMEZONE] The timezone: {id} is invalid. SQLSTATE: 22009"),
    }
}

fn change_zone(call: &Call) -> Result<ArrayRef> {
    let mut out = TimestampMicrosecondBuilder::with_capacity(call.rows);
    let id = |i: usize, row| named_zone(call.args[i].as_string::<i32>().value(row));
    // A time with a time zone is the local time in the session's.
    let times = cast(&call.args[2], &local())?;
    let times = times.as_primitive::<TimestampMicrosecondType>();
    for row in 0..call.rows {
        if call.any_null(row) {
            out.append_null();
            continue;
        }
        let (from, to) = (id(0, row)?, id(1, row)?);
        let instant = zone_of(&from)?.at_local(utc(times.value(row))?).utc();
        out.append_value(micros_of(zone_of(&to)?.at(instant).local));
    }
    Ok(Arc::new(out.finish()))
}

/// `months_between(end, start[, round])`. Months have 31 days, unless both days are the same or the
/// last of their month.
fn months_between(call: &Call) -> Result<ArrayRef> {
    let zone = Zone::parse(call.zone)?;
    let mut out = Float64Builder::with_capacity(call.rows);
    for row in 0..call.rows {
        let end = instant(&call.args[0], row, &zone, false)?;
        let start = instant(&call.args[1], row, &zone, false)?;
        let (Some(end), Some(start), false) = (end, start, call.any_null(row)) else {
            out.append_null();
            continue;
        };
        let (end, start) = (zone.at(utc(end)?).local, zone.at(utc(start)?).local);
        let months = (end.year() - start.year()) * 12 + end.month() as i32 - start.month() as i32;
        let is_last = |t: NaiveDateTime| (t + TimeDelta::days(1)).month() != t.month();
        if end.day() == start.day() || (is_last(end) && is_last(start)) {
            out.append_value(months as f64);
            continue;
        }
        let seconds = |t: NaiveDateTime| t.and_utc().timestamp().rem_euclid(86400);
        let days = end.day() as i64 - start.day() as i64;
        let seconds = days * 86400 + seconds(end) - seconds(start);
        let mut between = months as f64 + seconds as f64 / (31 * 86400) as f64;
        if call.args.get(2).is_none_or(|r| r.as_boolean().value(row)) {
            between = (between * 1e8).round() / 1e8;
        }
        out.append_value(between);
    }
    Ok(Arc::new(out.finish()))
}

fn make_ym_interval(call: &Call) -> Result<ArrayRef> {
    let part = |i: usize, row| {
        call.args
            .get(i)
            .map_or(0, |a| a.as_primitive::<Int32Type>().value(row))
    };
    let months = (0..call.rows).map(|row| {
        if call.any_null(row) {
            return Ok(None);
        }
        let months = part(0, row)
            .checked_mul(12)
            .and_then(|m| m.checked_add(part(1, row)));
        match months {
            Some(months) => Ok(Some(months)),
            None => exec_err!(
                "[INTERVAL_ARITHMETIC_OVERFLOW.WITHOUT_SUGGESTION] Integer overflow while \
                 operating with intervals. SQLSTATE: 22015"
            ),
        }
    });
    Ok(Arc::new(
        months.collect::<Result<IntervalYearMonthArray>>()?,
    ))
}

/// `sequence(start, stop[, step])` of integers, dates or times.
#[derive(Debug, PartialEq, Eq, Hash)]
struct Sequence {
    signature: Signature,
}

const LONGEST: i64 = 2_147_483_632;

fn boundaries<T>(start: i64, stop: i64) -> Result<T> {
    exec_err!(
        "Illegal sequence boundaries: {start} to {stop} by a step that does not go from the first \
         to the last"
    )
}

/// Integers in steps of `step`, which appends each to a list.
fn integers<T: ArrowPrimitiveType>(args: &[ArrayRef], rows: usize) -> Result<ArrayRef>
where
    T::Native: Into<i64> + TryFrom<i64>,
{
    let mut out = ListBuilder::new(PrimitiveBuilder::<T>::new());
    let value = |i: usize, row| -> i64 { args[i].as_primitive::<T>().value(row).into() };
    for row in 0..rows {
        if args.iter().any(|a| a.is_null(row)) {
            out.append_null();
            continue;
        }
        let (start, stop) = (value(0, row), value(1, row));
        let step = match args.len() {
            3 => value(2, row),
            _ if start <= stop => 1,
            _ => -1,
        };
        if start != stop && (step == 0 || (step > 0) != (start < stop)) {
            return boundaries(start, stop);
        }
        let last = match step {
            0 => 0,
            step => (stop as i128 - start as i128) / step as i128,
        };
        check_length(last)?;
        for i in 0..=last as i64 {
            let value = T::Native::try_from(start + i * step);
            out.values().append_option(value.ok());
        }
        out.append(true);
    }
    Ok(Arc::new(out.finish()))
}

fn check_length(last: i128) -> Result<()> {
    if last >= LONGEST as i128 {
        return exec_err!(
            "[COLLECTION_SIZE_LIMIT_EXCEEDED.PARAMETER] Can't create array with {} elements which \
             exceeding the array size limit {LONGEST}. SQLSTATE: 54000",
            last + 1
        );
    }
    Ok(())
}

/// `time`, `n` steps later.
fn later(time: NaiveDateTime, n: i64, months: i32, days: i32) -> Option<NaiveDateTime> {
    let months = n.checked_mul(months as i64)?;
    let size = Months::new(months.unsigned_abs().try_into().ok()?);
    let time = if months < 0 {
        time.checked_sub_months(size)
    } else {
        time.checked_add_months(size)
    }?;
    let days = n.checked_mul(days as i64)?;
    let size = Days::new(days.unsigned_abs());
    if days < 0 {
        time.checked_sub_days(size)
    } else {
        time.checked_add_days(size)
    }
}

/// Dates or times. `zone` is that of times that have one.
fn times(args: &[ArrayRef], rows: usize, zone: &Zone, items: &DataType) -> Result<ArrayRef> {
    let dates = items == &DataType::Date32;
    let starts = cast(&args[0], &local())?;
    let stops = cast(&args[1], &local())?;
    let starts = starts.as_primitive::<TimestampMicrosecondType>();
    let stops = stops.as_primitive::<TimestampMicrosecondType>();
    let mut lengths = vec![];
    let mut out = Int64Builder::new();
    let mut valid = vec![];
    for row in 0..rows {
        let is_valid = args.iter().all(|a| a.is_valid(row));
        valid.push(is_valid);
        if !is_valid {
            lengths.push(0);
            continue;
        }
        let (start, stop) = (starts.value(row), stops.value(row));
        let (months, days, nanos) = match args.get(2) {
            Some(steps) => {
                let step = steps.as_primitive::<IntervalMonthDayNanoType>().value(row);
                (step.months, step.days, step.nanoseconds)
            }
            None if start <= stop => (0, 1, 0),
            None => (0, -1, 0),
        };
        let mut micros = nanos / 1000;
        let mut days = days;
        if dates {
            let whole = micros / (86400 * MICROS);
            days += whole as i32;
            micros -= whole * 86400 * MICROS;
            if micros != 0 {
                return exec_err!(
                    "Illegal sequence of dates: the step must be of whole days or months"
                );
            }
        }
        let size = months as i64 * 28 * 86400 * MICROS + days as i64 * 86400 * MICROS + micros;
        if start != stop && (size == 0 || (size > 0) != (start < stop)) {
            return boundaries(start, stop);
        }
        check_length(if size == 0 {
            0
        } else {
            (stop as i128 - start as i128) / size as i128
        })?;
        let from = utc(start)?;
        let before = out.len();
        for n in 0.. {
            let Some(next) = later(from, n, months, days).map(|t| zone.at_local(t)) else {
                break;
            };
            let instant = next.utc() + TimeDelta::microseconds(n * micros);
            let local = micros_of(zone.at(instant).local);
            if (size >= 0 && local > stop) || (size < 0 && local < stop) {
                break;
            }
            out.append_value(if dates {
                local.div_euclid(86400 * MICROS)
            } else if matches!(items, DataType::Timestamp(_, Some(_))) {
                micros_of(instant)
            } else {
                local
            });
            if size == 0 {
                break;
            }
        }
        lengths.push(out.len() - before);
    }
    let values: ArrayRef = Arc::new(out.finish());
    let values = if dates {
        cast(&values, &DataType::Int32)?
    } else {
        values
    };
    let list = DataType::List(Arc::new(Field::new_list_field(items.clone(), true)));
    crate::lambda::list(&list, &lengths, values, Some(valid.into()))
}

impl ScalarUDFImpl for Sequence {
    fn name(&self) -> &str {
        "sequence"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        let mismatch = || {
            plan_err!(
                "[DATATYPE_MISMATCH.SEQUENCE_WRONG_INPUT_TYPES] Cannot resolve `sequence` due to \
                 data type mismatch: it takes two integers, dates or timestamps, and a step, not \
                 {arg_types:?}. SQLSTATE: 42K09"
            )
        };
        let (bounds, step) = match arg_types {
            [a, b] => ([a, b], None),
            [a, b, step] => ([a, b], Some(step)),
            _ => return mismatch(),
        };
        let mut all = bounds.to_vec();
        if bounds.iter().all(|t| t.is_integer() || t.is_null()) {
            all.extend(step);
            if !all.iter().all(|t| t.is_integer() || t.is_null()) {
                return mismatch();
            }
            let widest = all
                .iter()
                .filter(|t| t.is_integer())
                .max_by_key(|t| t.primitive_width());
            let widest = widest.map_or(DataType::Int32, |t| (*t).clone());
            return Ok(vec![widest; arg_types.len()]);
        }
        let is_time = |t: &DataType| matches!(t, DataType::Date32 | DataType::Timestamp(..));
        if !bounds.iter().all(|t| is_time(t) || t.is_null()) {
            return mismatch();
        }
        let to = if bounds.contains(&&DataType::Date32)
            && !bounds
                .iter()
                .any(|t| t.is_temporal() && *t != &DataType::Date32)
        {
            DataType::Date32
        } else {
            let zone = bounds.iter().find_map(|t| match t {
                DataType::Timestamp(_, zone) => zone.clone(),
                _ => None,
            });
            DataType::Timestamp(TimeUnit::Microsecond, zone)
        };
        let mut types = vec![to.clone(), to];
        match step {
            None => {}
            Some(DataType::Interval(_) | DataType::Duration(_) | DataType::Null) => {
                types.push(DataType::Interval(IntervalUnit::MonthDayNano))
            }
            Some(_) => return mismatch(),
        }
        Ok(types)
    }

    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType> {
        let items = Field::new_list_field(arg_types[0].clone(), true);
        Ok(DataType::List(Arc::new(items)))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let rows = args.number_rows;
        let arrays = args
            .args
            .iter()
            .map(|a| a.to_array(rows))
            .collect::<Result<Vec<_>>>()?;
        let items = arrays[0].data_type().clone();
        let out = match &items {
            DataType::Int8 => integers::<Int8Type>(&arrays, rows)?,
            DataType::Int16 => integers::<Int16Type>(&arrays, rows)?,
            DataType::Int32 => integers::<Int32Type>(&arrays, rows)?,
            DataType::Int64 => integers::<Int64Type>(&arrays, rows)?,
            DataType::Timestamp(_, Some(zone)) => times(&arrays, rows, &zone_of(zone)?, &items)?,
            DataType::Date32 | DataType::Timestamp(..) => {
                times(&arrays, rows, &zone_of("UTC")?, &items)?
            }
            other => return not_impl_err!("sequence of {other}"),
        };
        Ok(ColumnarValue::Array(out))
    }
}

/// The first day of the period of `unit` that `date` is in. `None` for other units.
fn first_day(unit: &str, date: NaiveDate) -> Option<NaiveDate> {
    match unit {
        "YEAR" | "YYYY" | "YY" => date.with_day(1)?.with_month(1),
        "QUARTER" => date.with_day(1)?.with_month(date.month0() / 3 * 3 + 1),
        "MONTH" | "MON" | "MM" => date.with_day(1),
        "WEEK" => date.checked_sub_days(Days::new(date.weekday().num_days_from_monday().into())),
        _ => None,
    }
}

/// `trunc(date, unit)`
fn truncate_dates(call: &Call) -> Result<ArrayRef> {
    let dates = call.args[0].as_primitive::<Date32Type>();
    let units = call.args[1].as_string::<i32>();
    let first = (0..call.rows).map(|row| {
        if call.any_null(row) {
            return None;
        }
        let date = dates.value_as_date(row)?;
        first_day(&units.value(row).to_ascii_uppercase(), date).map(Date32Type::from_naive_date)
    });
    Ok(Arc::new(first.collect::<Date32Array>()))
}

/// `date_trunc(unit, timestamp)`, in the time zone of the session.
fn truncate(call: &Call) -> Result<ArrayRef> {
    let units = call.args[0].as_string::<i32>();
    let times = call.args[1].as_primitive::<TimestampMicrosecondType>();
    let zone = Zone::parse(call.zone)?;
    let start = |row: usize| -> Result<Option<i64>> {
        if call.any_null(row) {
            return Ok(None);
        }
        let unit = units.value(row).to_ascii_uppercase();
        let micros = times.value(row);
        if let Some(size) = size_of(&unit) {
            let offset = zone.offset_at(utc(micros)?) * MICROS;
            return Ok(Some(micros - (micros + offset).rem_euclid(size)));
        }
        let date = zone.at(utc(micros)?).local.date();
        let date = match unit.as_str() {
            "DAY" | "DD" => Some(date),
            unit => first_day(unit, date),
        };
        let start = date.map(|date| zone.at_local(date.and_time(NaiveTime::MIN)).utc());
        Ok(start.map(|start| start.and_utc().timestamp_micros()))
    };
    let starts = (0..call.rows).map(start);
    let starts = starts.collect::<Result<TimestampMicrosecondArray>>()?;
    Ok(Arc::new(starts.with_timezone_opt(times.timezone())))
}

/// `time_trunc(unit, time)`
fn truncate_times(call: &Call) -> Result<ArrayRef> {
    let units = call.args[0].as_string::<i32>();
    let Some(times) = call.args[1].as_primitive_opt::<Time64MicrosecondType>() else {
        return not_impl_err!("time_trunc of {}", call.args[1].data_type());
    };
    let starts = (0..call.rows).map(|row| {
        if call.any_null(row) {
            return Ok(None);
        }
        let unit = units.value(row);
        match size_of(&unit.to_ascii_uppercase()) {
            Some(size) => Ok(Some(times.value(row) / size * size)),
            None => exec_err!(
                "[INVALID_PARAMETER_VALUE.TIME_UNIT] The value of parameter(s) `unit` in \
                 `time_trunc` is invalid: expects one of the units 'HOUR', 'MINUTE', 'SECOND', \
                 'MILLISECOND', 'MICROSECOND', but got '{unit}'. SQLSTATE: 22023"
            ),
        }
    });
    let starts = starts.collect::<Result<Time64MicrosecondArray>>()?;
    Ok(Arc::new(starts))
}

/// The microseconds in a unit that all days have the same number of.
fn size_of(unit: &str) -> Option<i64> {
    Some(match unit {
        "MICROSECOND" => 1,
        "MILLISECOND" => 1_000,
        "SECOND" => MICROS,
        "MINUTE" => 60 * MICROS,
        "HOUR" => 3_600 * MICROS,
        _ => return None,
    })
}

/// The whole units of `size` microseconds from 1970 to a timestamp.
fn since_epoch(call: &Call, size: i64) -> Result<ArrayRef> {
    let times = cast(&call.args[0], &local())?;
    let times = times.as_primitive::<TimestampMicrosecondType>();
    let units = times.unary::<_, Int64Type>(|micros| micros.div_euclid(size));
    Ok(Arc::new(units))
}
