// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Spark's functions of strings that neither datafusion-spark nor DataFusion has.

use std::sync::Arc;

use datafusion::arrow::array::{
    Array, ArrayRef, AsArray, BinaryBuilder, Int32Array, StringArray, StringBuilder,
};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{DataType, Decimal128Type, Float64Type, Int32Type, Int64Type};
use datafusion::common::{exec_err, not_impl_err, plan_err, Result};
use datafusion::logical_expr::ScalarUDF;

use crate::udf::Arg::{self, Any, Int, Text};
use crate::udf::{function, Call};

pub fn string_functions() -> Vec<Arc<ScalarUDF>> {
    let text = |_: &[DataType]| Ok(DataType::Utf8);
    vec![
        function("conv", &[Text, Int, Int], 0, text, conv),
        function(
            "format_number",
            &[Any, Any],
            0,
            format_number_type,
            format_number,
        ),
        function("mask", &[Text, Text, Text, Text, Text], 4, text, mask),
        function("encode", &[Text, Text], 0, |_| Ok(DataType::Binary), encode),
        function("decode", &[Arg::Binary, Text], 0, text, decode),
        validate_utf8(),
        try_validate_utf8(),
        function("locate", &[Text, Text, Int], 1, int, locate),
        // DataFusion's `strpos` has the names `position` and `instr`, and loses both when we
        // register `position`.
        function("position", &[Text, Text, Int], 1, int, locate),
        function("instr", &[Text, Text], 0, int, |call| {
            let args = vec![Arc::clone(&call.args[1]), Arc::clone(&call.args[0])];
            locate(&Call { args, ..*call })
        }),
    ]
}

fn int(_: &[DataType]) -> Result<DataType> {
    Ok(DataType::Int32)
}

/// `locate(substring, string[, start])`: where the substring is first found from `start`, counted
/// in characters from 1. 0 if it is not, and also if `start` is NULL or less than 1.
fn locate(call: &Call) -> Result<ArrayRef> {
    let (substrings, strings) = (
        call.args[0].as_string::<i32>(),
        call.args[1].as_string::<i32>(),
    );
    let starts = call.args.get(2).map(|a| a.as_primitive::<Int32Type>());
    let found = (0..call.rows).map(|row| {
        let start = match starts {
            Some(starts) if starts.is_null(row) => return Some(0),
            Some(starts) => starts.value(row),
            None => 1,
        };
        if substrings.is_null(row) || strings.is_null(row) {
            return None;
        }
        let Ok(skip) = usize::try_from(start - 1) else {
            return Some(0);
        };
        Some(find(substrings.value(row), strings.value(row), skip))
    });
    Ok(Arc::new(found.collect::<Int32Array>()))
}

/// Where `substring` is in `string` from the character at `skip`, counted from 1, or 0.
fn find(substring: &str, string: &str, skip: usize) -> i32 {
    // Spark finds an empty string at the start, wherever it looks from.
    if substring.is_empty() {
        return 1;
    }
    let Some((from, _)) = string.char_indices().nth(skip) else {
        return 0;
    };
    let Some(at) = string[from..].find(substring) else {
        return 0;
    };
    let at = string[..from + at].chars().count() + 1;
    i32::try_from(at).unwrap_or(i32::MAX)
}

pub fn validate_utf8() -> Arc<ScalarUDF> {
    let text = |_: &[DataType]| Ok(DataType::Utf8);
    function("validate_utf8", &[Arg::Binary], 0, text, |call| {
        utf8(call, true)
    })
}

pub fn try_validate_utf8() -> Arc<ScalarUDF> {
    let text = |_: &[DataType]| Ok(DataType::Utf8);
    function("try_validate_utf8", &[Arg::Binary], 0, text, |call| {
        utf8(call, false)
    })
}

fn utf8(call: &Call, strict: bool) -> Result<ArrayRef> {
    let mut out = StringBuilder::new();
    for value in call.args[0].as_binary::<i32>() {
        match value.map(std::str::from_utf8) {
            Some(Ok(text)) => out.append_value(text),
            Some(Err(_)) if strict => {
                return exec_err!(
                    "[INVALID_UTF8_STRING] Invalid UTF8 byte sequence found in string. SQLSTATE: \
                     22029"
                )
            }
            _ => out.append_null(),
        }
    }
    Ok(Arc::new(out.finish()))
}

/// `conv(number, from_base, to_base)`, of 64-bit numbers that are unsigned unless `to_base` is
/// negative.
fn conv(call: &Call) -> Result<ArrayRef> {
    let numbers = call.args[0].as_string::<i32>();
    let from = call.args[1].as_primitive::<Int32Type>();
    let to = call.args[2].as_primitive::<Int32Type>();
    let mut out = StringBuilder::new();
    for row in 0..call.rows {
        if call.any_null(row) {
            out.append_null();
            continue;
        }
        let (from, to) = (from.value(row), to.value(row));
        let text = numbers.value(row).trim_matches(' ');
        if !(2..=36).contains(&from) || !(2..=36).contains(&to.unsigned_abs()) || text.is_empty() {
            out.append_null();
            continue;
        }
        let (mut negative, digits) = match text.strip_prefix('-') {
            Some(digits) => (true, digits),
            None => (false, text),
        };
        let mut value = 0u64;
        for digit in digits.chars().map_while(|c| c.to_digit(from as u32)) {
            let next = value.checked_mul(from as u64);
            value = match next.and_then(|v| v.checked_add(digit as u64)) {
                Some(v) => v,
                None if call.ansi => {
                    return exec_err!(
                        "[ARITHMETIC_OVERFLOW] Overflow in function conv(). If necessary set \
                         \"spark.sql.ansi.enabled\" to \"false\" to bypass this error. SQLSTATE: \
                         22003"
                    )
                }
                None => {
                    value = u64::MAX;
                    break;
                }
            };
        }
        let mut value = value as i64;
        if negative && to > 0 {
            value = if value < 0 { -1 } else { -value };
        }
        if to < 0 && value < 0 {
            value = value.wrapping_neg();
            negative = true;
        }
        let mut value = value as u64;
        let base = to.unsigned_abs();
        let mut digits = vec![];
        loop {
            let digit = char::from_digit((value % base as u64) as u32, base);
            digits.push(digit.expect("less than the base").to_ascii_uppercase());
            value /= base as u64;
            if value == 0 {
                break;
            }
        }
        if negative && to < 0 {
            digits.push('-');
        }
        out.append_value(digits.iter().rev().collect::<String>());
    }
    Ok(Arc::new(out.finish()))
}

fn format_number_type(args: &[DataType]) -> Result<DataType> {
    let [number, format] = args else {
        return plan_err!("format_number takes a number and a format");
    };
    if !(number.is_numeric() || number.is_null())
        || !(format.is_integer() || format.is_string() || format.is_null())
    {
        return plan_err!(
            "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] format_number takes a number and a number of \
             decimal places or a format, not {number} and {format}. SQLSTATE: 42K09"
        );
    }
    Ok(DataType::Utf8)
}

/// The part of Java's `DecimalFormat` patterns that has one kind of number, without exponents and
/// percentages.
#[derive(Debug, PartialEq)]
struct NumberFormat {
    prefix: String,
    suffix: String,
    /// How many digits are between two commas, or 0.
    group: usize,
    least_integer: usize,
    least_fraction: usize,
    most_fraction: usize,
}

impl NumberFormat {
    fn places(n: usize) -> Self {
        Self {
            prefix: String::new(),
            suffix: String::new(),
            group: 3,
            least_integer: 1,
            least_fraction: n,
            most_fraction: n,
        }
    }

    fn parse(pattern: &str) -> Result<Self> {
        if pattern.is_empty() {
            return Ok(Self::places(0));
        }
        let digit = |c: char| "#0,.".contains(c);
        let start = pattern.find(digit).unwrap_or(pattern.len());
        let end = pattern.rfind(digit).map_or(start, |i| i + 1);
        let (prefix, number, suffix) = (&pattern[..start], &pattern[start..end], &pattern[end..]);
        let quoted = |s: &str| s.contains(['%', '\u{2030}', '\'', ';', 'E', '\u{a4}']);
        if quoted(prefix) || quoted(suffix) || !number.chars().all(digit) {
            return not_impl_err!("The pattern '{pattern}' of format_number");
        }
        let (integer, fraction) = number.split_once('.').unwrap_or((number, ""));
        let digits = integer.replace(',', "");
        let least_integer = digits.trim_start_matches('#');
        let least_fraction = fraction.trim_end_matches('#');
        if least_integer.contains('#') || least_fraction.contains(['#', ',', '.']) {
            return exec_err!("Malformed pattern \"{pattern}\"");
        }
        Ok(Self {
            prefix: prefix.into(),
            suffix: suffix.into(),
            group: integer.rfind(',').map_or(0, |i| integer.len() - i - 1),
            least_integer: least_integer.len(),
            least_fraction: least_fraction.len(),
            most_fraction: fraction.len(),
        })
    }

    /// Formats a number with the digits of `integer` and `fraction`, where `fraction` has
    /// `most_fraction` digits.
    fn format(&self, negative: bool, integer: &str, fraction: &str) -> String {
        let mut fraction = fraction;
        while fraction.len() > self.least_fraction && fraction.ends_with('0') {
            fraction = &fraction[..fraction.len() - 1];
        }
        let mut integer = integer.trim_start_matches('0').to_string();
        // Java writes one zero where there would be no digit.
        let least = if self.least_integer == 0 && fraction.is_empty() {
            1
        } else {
            self.least_integer
        };
        while integer.len() < least {
            integer.insert(0, '0');
        }
        let mut out = String::new();
        if negative {
            out.push('-');
        }
        out.push_str(&self.prefix);
        for (i, digit) in integer.chars().enumerate() {
            let left = integer.len() - i;
            if i > 0 && self.group > 0 && left.is_multiple_of(self.group) {
                out.push(',');
            }
            out.push(digit);
        }
        if !fraction.is_empty() {
            out.push('.');
            out.push_str(fraction);
        }
        out.push_str(&self.suffix);
        out
    }

    fn double(&self, n: f64) -> String {
        if n.is_nan() {
            return "NaN".into();
        }
        if n.is_infinite() {
            let sign = if n < 0.0 { "-" } else { "" };
            return format!("{sign}{}\u{221e}{}", self.prefix, self.suffix);
        }
        // Rust rounds the exact value half to even, as `DecimalFormat` does.
        let text = format!("{:.*}", self.most_fraction, n.abs());
        let (integer, fraction) = text.split_once('.').unwrap_or((&text, ""));
        self.format(n.is_sign_negative(), integer, fraction)
    }

    fn decimal(&self, n: i128, scale: i8) -> String {
        let mut scale = scale.max(0) as usize;
        let mut digits = n.unsigned_abs();
        if scale > self.most_fraction {
            let unit = 10u128.pow((scale - self.most_fraction) as u32);
            let (quotient, rest) = (digits / unit, digits % unit);
            let up = rest > unit / 2 || (rest == unit / 2 && quotient % 2 == 1);
            digits = quotient + up as u128;
            scale = self.most_fraction;
        }
        let text = format!("{digits:0width$}", width = scale + 1);
        let (integer, fraction) = text.split_at(text.len() - scale);
        let fraction = format!("{fraction:0<width$}", width = self.most_fraction);
        self.format(n < 0, integer, &fraction)
    }
}

fn format_number(call: &Call) -> Result<ArrayRef> {
    let (numbers, formats) = (&call.args[0], &call.args[1]);
    let places = (!formats.data_type().is_string())
        .then(|| cast(formats, &DataType::Int32))
        .transpose()?;
    let numbers = match numbers.data_type() {
        DataType::Decimal128(..) | DataType::Float64 => Arc::clone(numbers),
        t if t.is_integer() => cast(numbers, &DataType::Int64)?,
        _ => cast(numbers, &DataType::Float64)?,
    };
    let patterns = cast(formats, &DataType::Utf8)?;
    let patterns = patterns.as_string::<i32>();
    let mut parsed: Option<(String, NumberFormat)> = None;
    let mut out = StringBuilder::new();
    for row in 0..call.rows {
        if call.any_null(row) {
            out.append_null();
            continue;
        }
        if parsed
            .as_ref()
            .is_none_or(|(p, _)| p != patterns.value(row))
        {
            let format = match &places {
                Some(places) => match places.as_primitive::<Int32Type>().value(row) {
                    n if n < 0 => {
                        out.append_null();
                        continue;
                    }
                    n => NumberFormat::places(n as usize),
                },
                None => NumberFormat::parse(patterns.value(row))?,
            };
            parsed = Some((patterns.value(row).to_string(), format));
        }
        let format = &parsed.as_ref().expect("just parsed").1;
        out.append_value(match numbers.data_type() {
            DataType::Int64 => {
                format.decimal(numbers.as_primitive::<Int64Type>().value(row).into(), 0)
            }
            DataType::Decimal128(_, scale) => {
                format.decimal(numbers.as_primitive::<Decimal128Type>().value(row), *scale)
            }
            _ => format.double(numbers.as_primitive::<Float64Type>().value(row)),
        });
    }
    Ok(Arc::new(out.finish()))
}

/// `mask(text[, upper[, lower[, digit[, other]]]])`, where NULL keeps the characters of a kind.
fn mask(call: &Call) -> Result<ArrayRef> {
    let texts = call.args[0].as_string::<i32>();
    let masks: Vec<&StringArray> = call.args[1..].iter().map(|a| a.as_string()).collect();
    let mut out = StringBuilder::new();
    for row in 0..call.rows {
        if texts.is_null(row) {
            out.append_null();
            continue;
        }
        let mut replace = [Some('X'), Some('x'), Some('n'), None];
        for (replace, given) in replace.iter_mut().zip(&masks) {
            *replace = None;
            if given.is_valid(row) {
                let mut chars = given.value(row).chars();
                *replace = chars.next();
                if replace.is_none() || chars.next().is_some() {
                    return plan_err!(
                        "[DATATYPE_MISMATCH.INPUT_SIZE_NOT_ONE] Cannot resolve `mask` due to data \
                         type mismatch: Length of the replacements should be 1. SQLSTATE: 42K09"
                    );
                }
            }
        }
        let [upper, lower, digit, other] = replace;
        let masked = texts.value(row).chars().map(|c| {
            let mask = if c.is_uppercase() {
                upper
            } else if c.is_lowercase() {
                lower
            } else if c.is_ascii_digit() {
                digit
            } else {
                other
            };
            mask.unwrap_or(c)
        });
        out.append_value(masked.collect::<String>());
    }
    Ok(Arc::new(out.finish()))
}

/// The character sets that Spark takes.
#[derive(Clone, Copy)]
enum Charset {
    Ascii,
    Latin1,
    Utf8,
    /// Of 2 or 4 bytes, and whether the first byte is the lowest, if the name says so.
    Wide(usize, Option<bool>),
}

impl Charset {
    fn parse(name: &str, function: &str) -> Result<Self> {
        Ok(match name.to_ascii_uppercase().as_str() {
            "US-ASCII" => Self::Ascii,
            "ISO-8859-1" => Self::Latin1,
            "UTF-8" => Self::Utf8,
            "UTF-16BE" => Self::Wide(2, Some(false)),
            "UTF-16LE" => Self::Wide(2, Some(true)),
            "UTF-16" => Self::Wide(2, None),
            "UTF-32" => Self::Wide(4, None),
            _ => {
                return exec_err!(
                    "[INVALID_PARAMETER_VALUE.CHARSET] The value of parameter(s) `charset` in \
                     `{function}` is invalid: expects one of the iso-8859-1, us-ascii, utf-16, \
                     utf-16be, utf-16le, utf-32, utf-8, but got {name}. SQLSTATE: 22023"
                )
            }
        })
    }

    fn encode(self, text: &str) -> Option<Vec<u8>> {
        match self {
            Self::Utf8 => Some(text.as_bytes().to_vec()),
            Self::Ascii => text.is_ascii().then(|| text.as_bytes().to_vec()),
            Self::Latin1 => text.chars().map(|c| u8::try_from(c).ok()).collect(),
            Self::Wide(2, little) => {
                let units = text.encode_utf16();
                let mark = (little.is_none() && !text.is_empty()).then_some(0xfeff);
                let units = mark.into_iter().chain(units);
                Some(if little == Some(true) {
                    units.flat_map(u16::to_le_bytes).collect()
                } else {
                    units.flat_map(u16::to_be_bytes).collect()
                })
            }
            Self::Wide(..) => Some(
                text.chars()
                    .flat_map(|c| (c as u32).to_be_bytes())
                    .collect(),
            ),
        }
    }

    fn decode(self, bytes: &[u8]) -> Option<String> {
        let (size, little) = match self {
            Self::Utf8 => return String::from_utf8(bytes.to_vec()).ok(),
            Self::Ascii if !bytes.is_ascii() => return None,
            Self::Ascii | Self::Latin1 => return Some(bytes.iter().map(|b| *b as char).collect()),
            Self::Wide(size, little) => (size, little),
        };
        // Without a mark, the first byte is the highest.
        let (bytes, little) = match (little, size) {
            (Some(little), _) => (bytes, little),
            (None, 2) if bytes.starts_with(&[0xfe, 0xff]) => (&bytes[2..], false),
            (None, 2) if bytes.starts_with(&[0xff, 0xfe]) => (&bytes[2..], true),
            (None, 4) if bytes.starts_with(&[0, 0, 0xfe, 0xff]) => (&bytes[4..], false),
            (None, 4) if bytes.starts_with(&[0xff, 0xfe, 0, 0]) => (&bytes[4..], true),
            _ => (bytes, false),
        };
        let units = bytes.chunks(size).map(|unit| {
            let fold = |n: u32, b: &u8| n << 8 | *b as u32;
            (unit.len() == size).then(|| {
                if little {
                    unit.iter().rev().fold(0, fold)
                } else {
                    unit.iter().fold(0, fold)
                }
            })
        });
        let units: Vec<u32> = units.collect::<Option<_>>()?;
        if size == 4 {
            return units.into_iter().map(char::from_u32).collect();
        }
        char::decode_utf16(units.into_iter().map(|u| u as u16))
            .collect::<Result<_, _>>()
            .ok()
    }
}

fn encode(call: &Call) -> Result<ArrayRef> {
    let (texts, names) = (
        call.args[0].as_string::<i32>(),
        call.args[1].as_string::<i32>(),
    );
    let mut out = BinaryBuilder::new();
    for row in 0..call.rows {
        if call.any_null(row) {
            out.append_null();
            continue;
        }
        match Charset::parse(names.value(row), "encode")?.encode(texts.value(row)) {
            Some(bytes) => out.append_value(bytes),
            None => return malformed("encode", names.value(row)),
        }
    }
    Ok(Arc::new(out.finish()))
}

fn decode(call: &Call) -> Result<ArrayRef> {
    let (bytes, names) = (
        call.args[0].as_binary::<i32>(),
        call.args[1].as_string::<i32>(),
    );
    let mut out = StringBuilder::new();
    for row in 0..call.rows {
        if call.any_null(row) {
            out.append_null();
            continue;
        }
        match Charset::parse(names.value(row), "decode")?.decode(bytes.value(row)) {
            Some(text) => out.append_value(text),
            None => return malformed("decode", names.value(row)),
        }
    }
    Ok(Arc::new(out.finish()))
}

fn malformed<T>(function: &str, charset: &str) -> Result<T> {
    exec_err!(
        "[MALFORMED_CHARACTER_CODING] Invalid value found when performing `{function}` with \
         {charset}. SQLSTATE: 22000"
    )
}
