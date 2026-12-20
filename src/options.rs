// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! The options of the functions that read and write CSV and JSON, such as `dateFormat`.

use std::sync::Arc;

use datafusion::arrow::array::{Array, ArrayRef, AsArray, StringArray, StringBuilder};
use datafusion::arrow::compute::cast as arrow_cast;
use datafusion::arrow::datatypes::{
    DataType, Date32Type, Field, Fields, TimeUnit, TimestampMicrosecondType,
};
use datafusion::common::config::ConfigOptions;
use datafusion::common::{internal_err, not_impl_err, plan_err, Result, ScalarValue};
use datafusion::logical_expr::{lit, Expr};

use crate::cast::{constant, parse_date, parse_timestamp, text_of};
use crate::connect::{arrow_type, catalog_string, parse_schema};
use crate::datetime::{utc, Pattern, Zone};
use crate::time::{in_zone, micros_of, Parser};
use crate::udf::Call;

/// The names and values in the `map()` of options.
#[derive(Debug, Default)]
pub(crate) struct Options(Vec<(String, String)>);

impl Options {
    /// The options in an argument, which has to be a constant.
    pub fn plan(map: Option<Expr>, config: &ConfigOptions) -> Result<Self> {
        let Some(map) = map else {
            return Ok(Self::default());
        };
        let Ok(ScalarValue::Map(map)) = constant(map, config) else {
            return plan_err!(
                "[INVALID_OPTIONS.NON_MAP_FUNCTION] Invalid options: Must use the `map()` function \
                 for options. SQLSTATE: 42K06"
            );
        };
        if map.is_null(0) {
            return plan_err!(
                "[INVALID_OPTIONS.NON_MAP_FUNCTION] The options are NULL. SQLSTATE: 42K06"
            );
        }
        let (keys, values) = (map.keys(), map.values());
        if !map.is_empty() && !(keys.data_type().is_string() && values.data_type().is_string()) {
            return plan_err!(
                "[INVALID_OPTIONS.NON_STRING_TYPE] Invalid options: A type of keys and values in \
                 `map()` must be string, but got \"{}\". SQLSTATE: 42K06",
                catalog_string(map.data_type())
            );
        }
        let (keys, values) = (
            arrow_cast(keys, &DataType::Utf8)?,
            arrow_cast(values, &DataType::Utf8)?,
        );
        let (keys, values) = (keys.as_string::<i32>(), values.as_string::<i32>());
        let pairs = keys.iter().zip(values);
        Ok(Self(
            pairs
                .filter_map(|(k, v)| Some((k?.to_string(), v?.to_string())))
                .collect(),
        ))
    }

    /// The argument that plans have: a list of the names and values.
    pub fn to_expr(&self) -> Expr {
        let texts = self.0.iter().flat_map(|(k, v)| [k, v]);
        let texts: Vec<ScalarValue> = texts.map(|s| ScalarValue::Utf8(Some(s.clone()))).collect();
        lit(ScalarValue::List(ScalarValue::new_list_nullable(
            &texts,
            &DataType::Utf8,
        )))
    }

    /// The options in the last argument of a call with at least one row.
    pub fn of(call: &Call) -> Self {
        let list = call.args[call.args.len() - 1].as_list::<i32>().value(0);
        let list = list.as_string::<i32>();
        let mut texts = list.iter().flatten().map(str::to_string);
        let pairs = std::iter::from_fn(|| Some((texts.next()?, texts.next()?)));
        Self(pairs.collect())
    }

    pub fn get(&self, name: &str) -> Option<String> {
        // The last one counts.
        let mut found = self.0.iter().rev();
        let found = found.find(|(k, _)| k.eq_ignore_ascii_case(name));
        found.map(|(_, v)| v.clone())
    }

    pub fn text(&self, name: &str, default: &str) -> String {
        self.get(name).unwrap_or_else(|| default.to_string())
    }

    /// Gives an option a value, if it has none.
    pub fn set_default(&mut self, name: &str, value: &str) {
        if self.get(name).is_none() {
            self.0.push((name.to_string(), value.to_string()));
        }
    }

    pub fn flag(&self, name: &str, default: bool) -> Result<bool> {
        match self.get(name) {
            None => Ok(default),
            Some(v) if v.eq_ignore_ascii_case("true") => Ok(true),
            Some(v) if v.eq_ignore_ascii_case("false") => Ok(false),
            Some(_) => plan_err!("{name} flag can be true or false"),
        }
    }

    /// Locales have their own names of months and their own decimal points.
    pub fn check_locale(&self) -> Result<()> {
        // Spark also takes the region, as in `en-US`.
        match self.get("locale") {
            Some(locale) if !locale.to_lowercase().starts_with("en") => {
                not_impl_err!("The locale {locale} in the options")
            }
            _ => Ok(()),
        }
    }

    /// Whether `function` fails for a record that is malformed.
    pub fn fail_fast(&self, function: &str) -> Result<bool> {
        let mode = self.text("mode", "").to_uppercase();
        if mode == "DROPMALFORMED" {
            return plan_err!(
                "[PARSE_MODE_UNSUPPORTED] The function `{function}` doesn't support the \
                 DROPMALFORMED mode. Acceptable modes are PERMISSIVE and FAILFAST. SQLSTATE: 42601"
            );
        }
        Ok(mode == "FAILFAST")
    }

    /// The name of the field that gets the text of a record that is malformed.
    pub fn corrupt_record(&self) -> String {
        self.text("columnNameOfCorruptRecord", "_corrupt_record")
    }
}

/// Takes the arguments of `function`, which has `least` of them and may have the options after them.
pub(crate) fn take_arguments(
    function: &str,
    args: Vec<Expr>,
    least: usize,
) -> Result<(Vec<Expr>, Option<Expr>)> {
    if !(least..=least + 1).contains(&args.len()) {
        return plan_err!(
            "[WRONG_NUM_ARGS.WITHOUT_SUGGESTION] The `{function}` requires {least} or {} parameters \
             but the actual number is {}. SQLSTATE: 42605",
            least + 1,
            args.len()
        );
    }
    let mut args = args;
    let options = args.drain(least..).next();
    Ok((args, options))
}

/// The error for an argument that is not `expected`.
pub(crate) fn mismatch<T>(function: &str, expected: &str, given: &DataType) -> Result<T> {
    plan_err!(
        "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] Cannot resolve `{function}` due to data type \
         mismatch: it takes {expected}, not {}. SQLSTATE: 42K09",
        catalog_string(given)
    )
}

/// The type that the schema of `function` stands for, which is a constant.
pub(crate) fn schema_argument(
    function: &str,
    schema: Expr,
    config: &ConfigOptions,
) -> Result<DataType> {
    match text_of(schema, config)? {
        Some(text) => arrow_type(&parse_schema(&text)?),
        None => plan_err!("[UNEXPECTED_NULL] The schema of {function} is NULL"),
    }
}

/// The text whose schema `function` infers, which is a constant.
pub(crate) fn sample(
    function: &str,
    value: Expr,
    given: &DataType,
    config: &ConfigOptions,
) -> Result<String> {
    if !(given.is_string() || given.is_null()) {
        return mismatch(function, "a string", given);
    }
    match text_of(value, config)? {
        Some(text) => Ok(text),
        None => plan_err!(
            "[DATATYPE_MISMATCH.UNEXPECTED_NULL] Cannot resolve \"{function}(NULL)\" due to data \
             type mismatch: the argument must not be null. SQLSTATE: 42K09"
        ),
    }
}

/// A constant that gives a function its return type, which is the type of the items of the list.
pub(crate) fn return_type_expr(to: DataType) -> Result<Expr> {
    let list = DataType::List(Arc::new(Field::new_list_field(to, true)));
    Ok(lit(ScalarValue::try_from(&list)?))
}

/// The type that [`return_type_expr`] has as `list`.
pub(crate) fn item_type(list: &DataType) -> Result<DataType> {
    match list {
        DataType::List(item) => Ok(item.data_type().clone()),
        other => plan_err!("expected a list of the type to return, got {other}"),
    }
}

/// Checks the type of the field for malformed records, if there is one.
pub(crate) fn check_corrupt_record(fields: &Fields, name: &str) -> Result<()> {
    match fields.iter().find(|f| f.name() == name) {
        Some(field) if !field.data_type().is_string() => plan_err!(
            "[INVALID_CORRUPT_RECORD_TYPE] The column `{name}` for corrupt records must have the \
             nullable STRING type, but got \"{}\". SQLSTATE: 42804",
            catalog_string(field.data_type())
        ),
        _ => Ok(()),
    }
}

/// How dates and times are written.
#[derive(Debug)]
pub(crate) struct TimeFormats {
    pub date: Option<String>,
    pub timestamp: Option<String>,
    pub timestamp_ntz: Option<String>,
    time_zone: Option<String>,
}

impl TimeFormats {
    pub fn new(options: &Options) -> Result<Self> {
        let formats = Self {
            date: options.get("dateFormat"),
            timestamp: options.get("timestampFormat"),
            timestamp_ntz: options.get("timestampNTZFormat"),
            time_zone: options.get("timeZone"),
        };
        let patterns = [&formats.date, &formats.timestamp, &formats.timestamp_ntz];
        if patterns.iter().any(|p| p.is_some()) {
            options.check_locale()?;
        }
        Ok(formats)
    }

    pub fn zone<'a>(&'a self, session: Option<&'a str>) -> Result<Zone<'a>> {
        Zone::parse(self.time_zone.as_deref().or(session))
    }

    /// The texts of dates and timestamps. `None` for other types, and for dates that are written
    /// as a cast does.
    pub fn texts(&self, values: &ArrayRef, zone: &Zone) -> Result<Option<StringArray>> {
        let local = Zone::parse(None)?;
        let (pattern, zone) = match values.data_type() {
            DataType::Date32 => match &self.date {
                Some(pattern) => (pattern.as_str(), &local),
                None => return Ok(None),
            },
            DataType::Timestamp(TimeUnit::Microsecond, Some(_)) => {
                let pattern = self.timestamp.as_deref();
                (pattern.unwrap_or("yyyy-MM-dd'T'HH:mm:ss[.SSS][XXX]"), zone)
            }
            DataType::Timestamp(TimeUnit::Microsecond, None) => {
                let pattern = self.timestamp_ntz.as_deref();
                (pattern.unwrap_or("yyyy-MM-dd'T'HH:mm:ss[.SSS]"), &local)
            }
            _ => return Ok(None),
        };
        let pattern = Pattern::parse(pattern)?;
        let micros = |row| match values.data_type() {
            DataType::Date32 => {
                let days = values.as_primitive::<Date32Type>().value(row);
                i64::from(days) * 86_400_000_000
            }
            _ => values.as_primitive::<TimestampMicrosecondType>().value(row),
        };
        let mut out = StringBuilder::new();
        let mut text = String::new();
        for row in 0..values.len() {
            if values.is_null(row) {
                out.append_null();
                continue;
            }
            text.clear();
            pattern.format(&zone.at(utc(micros(row))?), &mut text)?;
            out.append_value(&text);
        }
        Ok(Some(out.finish()))
    }
}

/// Reads dates and times from text.
pub(crate) struct TimeReader<'a> {
    formats: &'a TimeFormats,
    zone: Zone<'a>,
    parser: Parser,
}

impl<'a> TimeReader<'a> {
    pub fn try_new(formats: &'a TimeFormats, session: Option<&'a str>) -> Result<Self> {
        Ok(Self {
            formats,
            zone: formats.zone(session)?,
            parser: Parser::default(),
        })
    }

    /// The days or microseconds since 1970 that `text` has. With a pattern, only a text that fits
    /// it is valid, and without one those that can be cast are.
    pub fn read(&mut self, text: &str, to: &DataType) -> Result<Option<i64>> {
        use DataType::*;
        let days = |date| i64::from(Date32Type::from_naive_date(date));
        let pattern = match to {
            Date32 => &self.formats.date,
            Timestamp(_, Some(_)) => &self.formats.timestamp,
            Timestamp(_, None) => &self.formats.timestamp_ntz,
            other => return internal_err!("{other} is not a date or time"),
        };
        let Some(pattern) = pattern else {
            return Ok(match to {
                Date32 => parse_date(text).map(days),
                Timestamp(_, Some(_)) => parse_timestamp(text, Some(&self.zone)),
                _ if has_time_zone(text) => None,
                _ => parse_timestamp(text, None),
            });
        };
        let Some(parsed) = self.parser.parse(text, pattern)? else {
            return Ok(None);
        };
        Ok(Some(match to {
            Timestamp(_, None) => micros_of(parsed.0),
            Timestamp(..) => in_zone(parsed, &self.zone)?,
            // The date of a text with a time zone is the one at that time in the session's.
            _ => {
                let time = utc(in_zone(parsed, &self.zone)?)?;
                days(self.zone.at(time).local.date())
            }
        }))
    }
}

/// Whether there is an offset or the name of a time zone after the time.
fn has_time_zone(text: &str) -> bool {
    let time = text.trim().split_once(['T', ' ']);
    time.is_some_and(|(_, time)| time.contains(|c: char| c.is_alphabetic() || "+-".contains(c)))
}
