// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Dates and times as text, in the patterns of Spark: `date_format`, `from_unixtime`, and
//! `to_char` and `to_varchar` of a date or time.
//!
//! The patterns are those of Java's `DateTimeFormatter`, less what Spark does not allow. See
//! <https://spark.apache.org/docs/latest/sql-ref-datetime-pattern.html>.

use std::fmt::Write;
use std::sync::Arc;

use chrono::{
    DateTime, Datelike, FixedOffset, MappedLocalTime, NaiveDateTime, Offset, TimeDelta, TimeZone,
    Timelike,
};
use chrono_tz::OffsetName;
use datafusion::arrow::array::{Array, ArrayRef, AsArray, StringArray, StringBuilder};
use datafusion::arrow::compute;
use datafusion::arrow::datatypes::{
    DataType, Date32Type, Int64Type, TimeUnit, TimestampMicrosecondType,
};
use datafusion::arrow::temporal_conversions::date32_to_datetime;
use datafusion::common::utils::take_function_args;
use datafusion::common::{exec_err, not_impl_err, plan_err, DataFusionError, Result, ScalarValue};
use datafusion::logical_expr::{
    ColumnarValue, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, Volatility,
};

/// The functions of this module.
pub fn datetime_functions() -> Vec<Arc<ScalarUDF>> {
    let mut functions: Vec<_> = ["date_format", "to_char", "to_varchar"]
        .map(|name| Arc::new(ScalarUDF::new_from_impl(DateFormat::new(name))))
        .into();
    functions.push(Arc::new(ScalarUDF::new_from_impl(FromUnixtime::new())));
    functions
}

const TIMESTAMP_PATTERN: &str = "yyyy-MM-dd HH:mm:ss";

pub(crate) const MONTHS: [&str; 12] = [
    "January",
    "February",
    "March",
    "April",
    "May",
    "June",
    "July",
    "August",
    "September",
    "October",
    "November",
    "December",
];

/// From Monday, as chrono counts.
const DAYS: [&str; 7] = [
    "Monday",
    "Tuesday",
    "Wednesday",
    "Thursday",
    "Friday",
    "Saturday",
    "Sunday",
];

/// One part of a pattern.
#[derive(Debug, PartialEq)]
pub(crate) enum Item {
    Literal(String),
    /// A letter, and how many times it is repeated.
    Field(char, usize),
    /// The start and the end of a part that text to parse need not have. Formatting writes it.
    Optional(bool),
}

/// A parsed pattern.
#[derive(Debug)]
pub(crate) struct Pattern {
    pub items: Vec<Item>,
    /// With an era, `y` is the year in it. Without one, it is the proleptic year, as in Spark.
    has_era: bool,
}

impl Pattern {
    pub fn parse(pattern: &str) -> Result<Self> {
        let mut items = vec![];
        let mut literal = String::new();
        let mut chars = pattern.chars().peekable();
        let mut optional_sections = 0;
        while let Some(c) = chars.next() {
            match c {
                '\'' => {
                    if chars.next_if_eq(&'\'').is_some() {
                        literal.push('\'');
                        continue;
                    }
                    loop {
                        match chars.next() {
                            Some('\'') if chars.next_if_eq(&'\'').is_some() => literal.push('\''),
                            Some('\'') => break,
                            Some(c) => literal.push(c),
                            None => return invalid_pattern(pattern),
                        }
                    }
                }
                'a'..='z' | 'A'..='Z' => {
                    let mut count = 1;
                    while chars.next_if_eq(&c).is_some() {
                        count += 1;
                    }
                    check_field(c, count, pattern)?;
                    if !literal.is_empty() {
                        items.push(Item::Literal(std::mem::take(&mut literal)));
                    }
                    items.push(Item::Field(c, count));
                }
                '[' | ']' if c == '[' || optional_sections > 0 => {
                    if !literal.is_empty() {
                        items.push(Item::Literal(std::mem::take(&mut literal)));
                    }
                    items.push(Item::Optional(c == '['));
                    if c == '[' {
                        optional_sections += 1;
                    } else {
                        optional_sections -= 1;
                    }
                }
                ']' | '#' | '{' | '}' => return unrecognized_pattern(pattern),
                c => literal.push(c),
            }
        }
        if !literal.is_empty() {
            items.push(Item::Literal(literal));
        }
        let has_era = items.iter().any(|i| matches!(i, Item::Field('G', _)));
        Ok(Self { items, has_era })
    }

    pub fn format(&self, time: &LocalTime, out: &mut String) -> Result<()> {
        for item in &self.items {
            match item {
                Item::Literal(text) => out.push_str(text),
                Item::Optional(_) => {}
                Item::Field(letter, count) => self.field(*letter, *count, time, out)?,
            }
        }
        Ok(())
    }

    fn field(&self, letter: char, count: usize, time: &LocalTime, out: &mut String) -> Result<()> {
        let local = &time.local;
        let number = |out: &mut String, n: u32| write!(out, "{n:0count$}");
        let name = |name: &str, short: bool| name[..if short { 3 } else { name.len() }].to_string();
        match letter {
            'G' => out.push_str(match (local.year() > 0, count) {
                (true, 4) => "Anno Domini",
                (true, _) => "AD",
                (false, 4) => "Before Christ",
                (false, _) => "BC",
            }),
            'y' => {
                let mut year = local.year();
                if self.has_era && year <= 0 {
                    year = 1 - year;
                }
                let digits = year.unsigned_abs();
                if count == 2 {
                    return Ok(write!(out, "{:02}", digits % 100)?);
                }
                if year < 0 {
                    out.push('-');
                } else if count >= 4 && digits >= 10u32.pow(count as u32) {
                    out.push('+');
                }
                number(out, digits)?;
            }
            'Q' | 'q' => {
                let quarter = local.month0() / 3 + 1;
                match count {
                    3 => write!(out, "Q{quarter}")?,
                    4 => {
                        let ordinal = ["1st", "2nd", "3rd", "4th"][quarter as usize - 1];
                        write!(out, "{ordinal} quarter")?
                    }
                    _ => number(out, quarter)?,
                }
            }
            'M' | 'L' if count < 3 => number(out, local.month())?,
            'M' | 'L' => out.push_str(&name(MONTHS[local.month0() as usize], count == 3)),
            'E' => {
                let day = local.weekday().num_days_from_monday() as usize;
                out.push_str(&name(DAYS[day], count < 4));
            }
            'd' => number(out, local.day())?,
            'D' => number(out, local.ordinal())?,
            'F' => number(out, local.day0() % 7 + 1)?,
            'a' => out.push_str(if local.hour() < 12 { "AM" } else { "PM" }),
            'H' => number(out, local.hour())?,
            'k' => number(out, if local.hour() == 0 { 24 } else { local.hour() })?,
            'K' => number(out, local.hour() % 12)?,
            'h' => number(out, local.hour12().1)?,
            'm' => number(out, local.minute())?,
            's' => number(out, local.second())?,
            'S' => write!(out, "{:09}", local.nanosecond())
                .map(|()| out.truncate(out.len() - (9 - count)))?,
            'V' => out.push_str(time.zone.id),
            'z' => out.push_str(&time.zone_name(count == 4)?),
            'O' => time.gmt_offset(count == 4, out)?,
            'Z' if count == 4 => time.gmt_offset(true, out)?,
            'Z' if count == 5 => time.offset('X', 5, out)?,
            'Z' => time.offset('x', 2, out)?,
            'X' | 'x' => time.offset(letter, count, out)?,
            other => return exec_err!("pattern letter {other}"),
        }
        Ok(())
    }
}

/// Whether Spark formats with `letter` repeated `count` times.
fn check_field(letter: char, count: usize, pattern: &str) -> Result<()> {
    let most = match letter {
        'F' | 'a' => 1,
        'd' | 'h' | 'k' | 'K' | 'H' | 'm' | 's' => 2,
        'D' => 3,
        'G' | 'M' | 'L' | 'E' | 'Q' | 'q' | 'z' => 4,
        'X' | 'x' | 'Z' => 5,
        'y' => 6,
        'S' => 9,
        'V' if count == 2 => 2,
        'O' if count == 1 || count == 4 => 4,
        'g' => {
            return not_impl_err!("The letter `g` in the datetime pattern '{pattern}'");
        }
        'A' | 'B' | 'n' | 'N' | 'p' => {
            return exec_err!(
                "[INVALID_DATETIME_PATTERN.ILLEGAL_CHARACTER] Unrecognized datetime pattern: \
                 {pattern}. Illegal pattern character found in datetime pattern: {letter}. \
                 SQLSTATE: 22007"
            );
        }
        _ => 0,
    };
    if count <= most {
        Ok(())
    } else if most == 0 && !matches!(letter, 'Y' | 'W' | 'w' | 'u' | 'e' | 'c') {
        invalid_pattern(pattern)
    } else {
        unrecognized_pattern(pattern)
    }
}

fn invalid_pattern<T>(pattern: &str) -> Result<T> {
    exec_err!(
        "[INVALID_DATETIME_PATTERN.WITH_SUGGESTION] Unrecognized datetime pattern: '{pattern}'. \
         SQLSTATE: 22007"
    )
}

pub(crate) fn unrecognized_pattern<T>(pattern: &str) -> Result<T> {
    exec_err!(
        "[INCONSISTENT_BEHAVIOR_CROSS_VERSION.DATETIME_PATTERN_RECOGNITION] Fail to recognize \
         '{pattern}' pattern in the DateTimeFormatter. SQLSTATE: 42K0B"
    )
}

/// The session's time zone.
pub(crate) struct Zone<'a> {
    id: &'a str,
    kind: ZoneKind,
}

enum ZoneKind {
    Named(chrono_tz::Tz),
    Offset(FixedOffset),
}

impl<'a> Zone<'a> {
    pub fn parse(id: Option<&'a str>) -> Result<Self> {
        let id = id.unwrap_or("UTC");
        let kind = if let Ok(tz) = id.parse() {
            ZoneKind::Named(tz)
        } else if let Ok(offset) = id.parse() {
            ZoneKind::Offset(offset)
        } else {
            return exec_err!("[INVALID_TIMEZONE] The timezone: {id} is invalid. SQLSTATE: 22009");
        };
        Ok(Self { id, kind })
    }

    /// The local time at an instant.
    pub fn at(&self, utc: NaiveDateTime) -> LocalTime<'_> {
        let (offset, abbreviation) = match &self.kind {
            ZoneKind::Named(tz) => {
                let offset = tz.offset_from_utc_datetime(&utc);
                (offset.fix(), offset.abbreviation().map(str::to_string))
            }
            ZoneKind::Offset(offset) => (*offset, None),
        };
        LocalTime {
            zone: self,
            local: utc + offset,
            offset,
            abbreviation,
        }
    }

    /// The seconds that local time is ahead of UTC at an instant.
    pub fn offset_at(&self, utc: NaiveDateTime) -> i64 {
        let offset = match &self.kind {
            ZoneKind::Named(tz) => tz.offset_from_utc_datetime(&utc).fix(),
            ZoneKind::Offset(offset) => *offset,
        };
        offset.local_minus_utc().into()
    }

    /// `local` in this zone. A time that the clocks skip moves forward, and of one that they
    /// repeat it is the first, as in Java.
    pub fn at_local(&self, local: NaiveDateTime) -> LocalTime<'_> {
        let offset_of = |local: &NaiveDateTime| match &self.kind {
            ZoneKind::Named(tz) => match tz.offset_from_local_datetime(local) {
                MappedLocalTime::Single(o) | MappedLocalTime::Ambiguous(o, _) => Some(o.fix()),
                MappedLocalTime::None => None,
            },
            ZoneKind::Offset(offset) => Some(*offset),
        };
        let offset = offset_of(&local)
            .or_else(|| offset_of(&(local - TimeDelta::days(1))))
            .unwrap_or_else(|| FixedOffset::east_opt(0).expect("zero is in range"));
        self.at(local - offset)
    }
}

/// A date and time in a time zone.
pub(crate) struct LocalTime<'a> {
    zone: &'a Zone<'a>,
    pub local: NaiveDateTime,
    offset: FixedOffset,
    abbreviation: Option<String>,
}

impl LocalTime<'_> {
    pub fn utc(&self) -> NaiveDateTime {
        self.local - self.offset
    }

    fn zone_name(&self, full: bool) -> Result<String> {
        if matches!(self.zone.id, "UTC" | "Etc/UTC") {
            let name = if full {
                "Coordinated Universal Time"
            } else {
                "UTC"
            };
            return Ok(name.to_string());
        }
        match (&self.zone.kind, &self.abbreviation) {
            (ZoneKind::Offset(_), _) => Ok(self.zone.id.to_string()),
            // The time zone database has an offset such as `+03` where a zone has no
            // abbreviation, and Java has names of its own for those.
            // It also has `LMT` for the local time from before there were time zones.
            (_, Some(name)) if !full && name.starts_with(char::is_alphabetic) && name != "LMT" => {
                Ok(name.clone())
            }
            _ => not_impl_err!(
                "The name of the time zone {} in a datetime pattern",
                self.zone.id
            ),
        }
    }

    /// The sign, hours, minutes and seconds of the offset.
    fn offset_parts(&self) -> (char, i32, i32, i32) {
        let seconds = self.offset.local_minus_utc();
        let sign = if seconds < 0 { '-' } else { '+' };
        let seconds = seconds.abs();
        (sign, seconds / 3600, seconds / 60 % 60, seconds % 60)
    }

    /// `GMT-5`, or `GMT-05:00` if `full`.
    fn gmt_offset(&self, full: bool, out: &mut String) -> Result<()> {
        out.push_str("GMT");
        let (sign, hours, minutes, seconds) = self.offset_parts();
        if (hours, minutes, seconds) == (0, 0, 0) {
            return Ok(());
        }
        if full {
            write!(out, "{sign}{hours:02}:{minutes:02}")?;
        } else {
            write!(out, "{sign}{hours}")?;
            if minutes != 0 || seconds != 0 {
                write!(out, ":{minutes:02}")?;
            }
        }
        if seconds != 0 {
            write!(out, ":{seconds:02}")?;
        }
        Ok(())
    }

    /// The offset in the formats of `X`, which writes none as `Z`, and `x`.
    fn offset(&self, letter: char, count: usize, out: &mut String) -> Result<()> {
        let (sign, hours, minutes, seconds) = self.offset_parts();
        if letter == 'X' && (hours, minutes, seconds) == (0, 0, 0) {
            out.push('Z');
            return Ok(());
        }
        let colon = if matches!(count, 3 | 5) { ":" } else { "" };
        write!(out, "{sign}{hours:02}")?;
        if count > 1 || minutes != 0 {
            write!(out, "{colon}{minutes:02}")?;
        }
        if count > 3 && seconds != 0 {
            write!(out, "{colon}{seconds:02}")?;
        }
        Ok(())
    }
}

/// Formats each row for which `time` gives a time, with the pattern in the same row.
fn format_rows<'a>(
    rows: usize,
    patterns: &ColumnarValue,
    time: impl Fn(usize) -> Result<Option<LocalTime<'a>>>,
) -> Result<ArrayRef> {
    let patterns = match patterns {
        ColumnarValue::Scalar(p) => p.to_array()?,
        ColumnarValue::Array(p) => Arc::clone(p),
    };
    let patterns: &StringArray = patterns.as_string();
    let mut parsed: Option<(&str, Pattern)> = None;
    let mut out = StringBuilder::new();
    let mut text = String::new();
    for row in 0..rows {
        let pattern_row = if patterns.len() == 1 { 0 } else { row };
        let time = if patterns.is_null(pattern_row) {
            None
        } else {
            time(row)?
        };
        let Some(time) = time else {
            out.append_null();
            continue;
        };
        let pattern = patterns.value(pattern_row);
        if parsed.as_ref().is_none_or(|(p, _)| *p != pattern) {
            parsed = Some((pattern, Pattern::parse(pattern)?));
        }
        let (_, pattern) = parsed.as_ref().expect("just parsed");
        text.clear();
        pattern.format(&time, &mut text)?;
        out.append_value(&text);
    }
    Ok(Arc::new(out.finish()))
}

pub(crate) fn utc(micros: i64) -> Result<NaiveDateTime> {
    DateTime::from_timestamp_micros(micros)
        .map(|t| t.naive_utc())
        .ok_or_else(|| DataFusionError::Execution(format!("timestamp {micros} is out of range")))
}

/// `date_format(time, pattern)`.
#[derive(Debug, PartialEq, Eq, Hash)]
struct DateFormat {
    name: &'static str,
    signature: Signature,
}

impl DateFormat {
    fn new(name: &'static str) -> Self {
        Self {
            name,
            signature: Signature::user_defined(Volatility::Stable),
        }
    }
}

impl ScalarUDFImpl for DateFormat {
    fn name(&self) -> &str {
        self.name
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        let [time, pattern] = take_function_args(self.name, arg_types)?;
        let time = match time {
            DataType::Null => DataType::Timestamp(TimeUnit::Microsecond, None),
            DataType::Timestamp(_, tz) => DataType::Timestamp(TimeUnit::Microsecond, tz.clone()),
            DataType::Date32 | DataType::Date64 => DataType::Date32,
            t if t.is_string() => DataType::Utf8,
            t if t.is_numeric() && self.name != "date_format" => {
                return not_impl_err!("{} of a number", self.name)
            }
            other => {
                return plan_err!(
                    "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] {} takes a timestamp, not {other}",
                    self.name
                )
            }
        };
        if !pattern.is_string() && !pattern.is_null() {
            return plan_err!(
                "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] The pattern of {} must be a string, not \
                 {pattern}",
                self.name
            );
        }
        Ok(vec![time, DataType::Utf8])
    }

    fn return_type(&self, _: &[DataType]) -> Result<DataType> {
        Ok(DataType::Utf8)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let zone_id = args
            .config_options
            .execution
            .time_zone
            .as_ref()
            .map(|z| z.as_str());
        let zone = Zone::parse(zone_id)?;
        let scalar = args
            .args
            .iter()
            .all(|a| matches!(a, ColumnarValue::Scalar(_)));
        let rows = if scalar { 1 } else { args.number_rows };
        let mut times = args.args[0].to_array(rows)?;
        if times.data_type() == &DataType::Utf8 {
            // A string without a time zone is in the session's.
            let tz = zone_id.unwrap_or("UTC").into();
            let timestamp = DataType::Timestamp(TimeUnit::Microsecond, Some(tz));
            let options = compute::CastOptions {
                safe: !args.config_options.execution.enable_ansi_mode,
                ..Default::default()
            };
            times = compute::cast_with_options(&times, &timestamp, &options)?;
        }
        let out = format_rows(rows, &args.args[1], |row| {
            if times.is_null(row) {
                return Ok(None);
            }
            Ok(Some(match times.data_type() {
                DataType::Date32 => {
                    let days = times.as_primitive::<Date32Type>().value(row);
                    let Some(date) = date32_to_datetime(days) else {
                        return exec_err!("date {days} is out of range");
                    };
                    zone.at_local(date)
                }
                tz => {
                    let time = utc(times.as_primitive::<TimestampMicrosecondType>().value(row))?;
                    if matches!(tz, DataType::Timestamp(_, Some(_))) {
                        zone.at(time)
                    } else {
                        zone.at_local(time)
                    }
                }
            }))
        })?;
        to_columnar(out, scalar)
    }
}

fn to_columnar(values: ArrayRef, scalar: bool) -> Result<ColumnarValue> {
    Ok(if scalar {
        ColumnarValue::Scalar(ScalarValue::try_from_array(&values, 0)?)
    } else {
        ColumnarValue::Array(values)
    })
}

/// `from_unixtime(seconds[, pattern])`, which DataFusion returns a timestamp for.
#[derive(Debug, PartialEq, Eq, Hash)]
struct FromUnixtime {
    signature: Signature,
}

impl FromUnixtime {
    fn new() -> Self {
        Self {
            signature: Signature::user_defined(Volatility::Stable),
        }
    }
}

impl ScalarUDFImpl for FromUnixtime {
    fn name(&self) -> &str {
        "from_unixtime"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        let (seconds, pattern) = match arg_types {
            [seconds] => (seconds, None),
            [seconds, pattern] => (seconds, Some(pattern)),
            _ => return plan_err!("from_unixtime takes one or two arguments"),
        };
        let text = |t: &DataType| t.is_string() || t.is_null();
        if !(seconds.is_numeric() || text(seconds)) || !pattern.is_none_or(text) {
            return plan_err!(
                "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] from_unixtime takes a number of seconds \
                 and a pattern, not {arg_types:?}"
            );
        }
        Ok([DataType::Int64, DataType::Utf8][..arg_types.len()].to_vec())
    }

    fn return_type(&self, _: &[DataType]) -> Result<DataType> {
        Ok(DataType::Utf8)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let zone = Zone::parse(
            args.config_options
                .execution
                .time_zone
                .as_ref()
                .map(|z| z.as_str()),
        )?;
        let scalar = args
            .args
            .iter()
            .all(|a| matches!(a, ColumnarValue::Scalar(_)));
        let rows = if scalar { 1 } else { args.number_rows };
        let seconds = args.args[0].to_array(rows)?;
        let seconds = seconds.as_primitive::<Int64Type>();
        let default = ColumnarValue::Scalar(ScalarValue::from(TIMESTAMP_PATTERN));
        let out = format_rows(rows, args.args.get(1).unwrap_or(&default), |row| {
            if seconds.is_null(row) {
                return Ok(None);
            }
            // Spark's multiplication wraps too.
            let time = utc(seconds.value(row).wrapping_mul(1_000_000))?;
            Ok(Some(zone.at(time)))
        })?;
        to_columnar(out, scalar)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn format(zone: &str, local: &str, pattern: &str) -> Result<String> {
        let zone = Zone::parse(Some(zone))?;
        let local = NaiveDateTime::parse_from_str(local, "%Y-%m-%d %H:%M:%S%.f").unwrap();
        let mut out = String::new();
        Pattern::parse(pattern)?.format(&zone.at_local(local), &mut out)?;
        Ok(out)
    }

    /// The answers of Spark 4.1.1 to `date_format`: the session's time zone, the time, the pattern
    /// and the answer.
    #[rustfmt::skip]
    const SPARK: &[(&str, &str, &str, &str)] = &[
        ("UTC", "2024-02-03 04:05:06.789012", "G", "AD"),
        ("UTC", "2024-02-03 04:05:06.789012", "GGGG", "Anno Domini"),
        ("UTC", "2024-02-03 04:05:06.789012", "y", "2024"),
        ("UTC", "2024-02-03 04:05:06.789012", "yy", "24"),
        ("UTC", "2024-02-03 04:05:06.789012", "yyy", "2024"),
        ("UTC", "2024-02-03 04:05:06.789012", "yyyy", "2024"),
        ("UTC", "2024-02-03 04:05:06.789012", "yyyyyy", "002024"),
        ("UTC", "2024-02-03 04:05:06.789012", "Q", "1"),
        ("UTC", "2024-02-03 04:05:06.789012", "QQ", "01"),
        ("UTC", "2024-02-03 04:05:06.789012", "QQQ", "Q1"),
        ("UTC", "2024-02-03 04:05:06.789012", "QQQQ", "1st quarter"),
        ("UTC", "2024-02-03 04:05:06.789012", "q", "1"),
        ("UTC", "2024-02-03 04:05:06.789012", "M", "2"),
        ("UTC", "2024-02-03 04:05:06.789012", "MM", "02"),
        ("UTC", "2024-02-03 04:05:06.789012", "MMM", "Feb"),
        ("UTC", "2024-02-03 04:05:06.789012", "MMMM", "February"),
        ("UTC", "2024-02-03 04:05:06.789012", "LLL", "Feb"),
        ("UTC", "2024-02-03 04:05:06.789012", "d", "3"),
        ("UTC", "2024-02-03 04:05:06.789012", "dd", "03"),
        ("UTC", "2024-02-03 04:05:06.789012", "D", "34"),
        ("UTC", "2024-02-03 04:05:06.789012", "DDD", "034"),
        ("UTC", "2024-02-03 04:05:06.789012", "F", "3"),
        ("UTC", "2024-02-03 04:05:06.789012", "E", "Sat"),
        ("UTC", "2024-02-03 04:05:06.789012", "EEEE", "Saturday"),
        ("UTC", "2024-02-03 04:05:06.789012", "a", "AM"),
        ("UTC", "2024-02-03 04:05:06.789012", "h", "4"),
        ("UTC", "2024-02-03 04:05:06.789012", "hh", "04"),
        ("UTC", "2024-02-03 04:05:06.789012", "K", "4"),
        ("UTC", "2024-02-03 04:05:06.789012", "kk", "04"),
        ("UTC", "2024-02-03 04:05:06.789012", "H", "4"),
        ("UTC", "2024-02-03 04:05:06.789012", "HH", "04"),
        ("UTC", "2024-02-03 04:05:06.789012", "m", "5"),
        ("UTC", "2024-02-03 04:05:06.789012", "s", "6"),
        ("UTC", "2024-02-03 04:05:06.789012", "S", "7"),
        ("UTC", "2024-02-03 04:05:06.789012", "SSS", "789"),
        ("UTC", "2024-02-03 04:05:06.789012", "SSSSSSSSS", "789012000"),
        ("UTC", "2024-02-03 04:05:06.789012", "VV", "UTC"),
        ("UTC", "2024-02-03 04:05:06.789012", "z", "UTC"),
        ("UTC", "2024-02-03 04:05:06.789012", "zzzz", "Coordinated Universal Time"),
        ("UTC", "2024-02-03 04:05:06.789012", "O", "GMT"),
        ("UTC", "2024-02-03 04:05:06.789012", "X", "Z"),
        ("UTC", "2024-02-03 04:05:06.789012", "XXX", "Z"),
        ("UTC", "2024-02-03 04:05:06.789012", "x", "+00"),
        ("UTC", "2024-02-03 04:05:06.789012", "xxx", "+00:00"),
        ("UTC", "2024-02-03 04:05:06.789012", "Z", "+0000"),
        ("UTC", "2024-02-03 04:05:06.789012", "ZZZZ", "GMT"),
        ("UTC", "2024-02-03 04:05:06.789012", "ZZZZZ", "Z"),
        ("UTC", "0099-03-01 00:00:00", "yy", "99"),
        ("UTC", "0099-03-01 00:00:00", "yyy", "099"),
        ("UTC", "0099-03-01 00:00:00", "yyyy", "0099"),
        ("UTC", "0099-03-01 00:00:00", "DD", "60"),
        ("UTC", "0099-03-01 00:00:00", "F", "1"),
        ("UTC", "0099-03-01 00:00:00", "h", "12"),
        ("UTC", "0099-03-01 00:00:00", "K", "0"),
        ("UTC", "0099-03-01 00:00:00", "k", "24"),
        ("UTC", "0099-03-01 00:00:00", "a", "AM"),
        ("UTC", "2024-02-03 04:05:06.789012", "yyyy-MM-dd HH:mm:ss.SSSSSS", "2024-02-03 04:05:06.789012"),
        ("UTC", "2024-02-03 04:05:06.789012", "yyyy-MM-dd'T'HH:mm:ssXXX", "2024-02-03T04:05:06Z"),
        ("UTC", "2024-02-03 04:05:06.789012", "''yyyy''", "'2024'"),
        ("UTC", "2024-02-03 04:05:06.789012", "'it''s' yyyy", "it's 2024"),
        ("UTC", "2024-02-03 04:05:06.789012", "yyyy[-MM]", "2024-02"),
        ("UTC", "2024-02-03 04:05:06.789012", "yyyy年", "2024年"),
        ("UTC", "2024-02-03 04:05:06.789012", "EEEE, d MMMM yyyy", "Saturday, 3 February 2024"),
        ("UTC", "2024-02-03 04:05:06.789012", "h:mm a", "4:05 AM"),
        ("UTC", "2024-02-03 04:05:06.789012", "", ""),
        ("America/New_York", "1999-12-31 23:59:59", "VV", "America/New_York"),
        ("America/New_York", "1999-12-31 23:59:59", "z", "EST"),
        ("America/New_York", "1999-12-31 23:59:59", "O", "GMT-5"),
        ("America/New_York", "1999-12-31 23:59:59", "OOOO", "GMT-05:00"),
        ("America/New_York", "1999-12-31 23:59:59", "X", "-05"),
        ("America/New_York", "1999-12-31 23:59:59", "XX", "-0500"),
        ("America/New_York", "1999-12-31 23:59:59", "XXX", "-05:00"),
        ("America/New_York", "1999-12-31 23:59:59", "x", "-05"),
        ("America/New_York", "1999-12-31 23:59:59", "Z", "-0500"),
        ("America/New_York", "1999-12-31 23:59:59", "ZZZZ", "GMT-05:00"),
        ("America/New_York", "0099-03-01 00:00:00", "O", "GMT-4:56:02"),
        ("America/New_York", "0099-03-01 00:00:00", "OOOO", "GMT-04:56:02"),
        ("America/New_York", "0099-03-01 00:00:00", "X", "-0456"),
        ("America/New_York", "0099-03-01 00:00:00", "XXX", "-04:56"),
        ("America/New_York", "0099-03-01 00:00:00", "XXXX", "-045602"),
        ("America/New_York", "0099-03-01 00:00:00", "XXXXX", "-04:56:02"),
        ("Asia/Kolkata", "1999-12-31 23:59:59", "z", "IST"),
        ("Asia/Kolkata", "1999-12-31 23:59:59", "O", "GMT+5:30"),
        ("Asia/Kolkata", "1999-12-31 23:59:59", "X", "+0530"),
        ("Asia/Kolkata", "1999-12-31 23:59:59", "XXX", "+05:30"),
        ("Asia/Kolkata", "1999-12-31 23:59:59", "xx", "+0530"),
    ];

    #[test]
    fn formats_as_spark_does() {
        for (zone, time, pattern, expected) in SPARK {
            let text = format(zone, time, pattern).unwrap();
            assert_eq!(&text, expected, "{pattern} of {time} in {zone}");
        }
    }

    #[test]
    fn patterns_that_spark_rejects_are_errors() {
        let time = "2024-02-03 04:05:06";
        for pattern in [
            "yyyyyyy",
            "YYYY",
            "uuuu",
            "QQQQQ",
            "MMMMM",
            "ddd",
            "w",
            "e",
            "aa",
            "HHH",
            "SSSSSSSSSS",
            "n",
            "V",
            "zzzzz",
            "OO",
            "XXXXXX",
            "b",
            "#",
            "yyyy'",
            "yyyy-MM-dd]",
            "yyyy T",
        ] {
            let err = format("UTC", time, pattern).unwrap_err().to_string();
            assert!(err.contains("SQLSTATE"), "{pattern}: {err}");
        }
        // Spark has an answer for these.
        for (zone, time, pattern) in [
            ("UTC", time, "g"),
            ("America/New_York", time, "zzzz"),
            ("America/New_York", "0099-03-01 00:00:00", "z"),
        ] {
            let err = format(zone, time, pattern).unwrap_err();
            assert!(err.to_string().contains("not implemented"), "{err}");
        }
    }

    #[test]
    fn years_outside_four_digits() {
        let long = DateTime::UNIX_EPOCH.naive_utc().with_year(12024).unwrap();
        let before_christ = DateTime::UNIX_EPOCH.naive_utc().with_year(-1199).unwrap();
        let zone = Zone::parse(None).unwrap();
        for (time, pattern, expected) in [
            (long, "yyyy", "+12024"),
            (long, "y-MM", "12024-01"),
            (before_christ, "yyyy", "-1199"),
            (before_christ, "yyyy G", "1200 BC"),
        ] {
            let mut out = String::new();
            Pattern::parse(pattern)
                .unwrap()
                .format(&zone.at(time), &mut out)
                .unwrap();
            assert_eq!(out, expected, "{pattern}");
        }
    }

    #[test]
    fn local_times_that_clocks_skip_or_repeat() {
        let pattern = "HH:mm z";
        let zone = "America/New_York";
        let skipped = format(zone, "2024-03-10 02:30:00", pattern).unwrap();
        assert_eq!(skipped, "03:30 EDT");
        let repeated = format(zone, "2024-11-03 01:30:00", pattern).unwrap();
        assert_eq!(repeated, "01:30 EDT");
    }
}
