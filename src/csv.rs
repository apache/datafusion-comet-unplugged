// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! `from_csv`, `to_csv` and `schema_of_csv`.
//!
//! Spark reads and writes CSV with the univocity library, whose rules for quotes and escapes the
//! [`Dialect`] follows.

use std::fmt::Write;
use std::sync::{Arc, LazyLock};

use datafusion::arrow::array::{
    new_null_array, Array, ArrayRef, AsArray, Int64Array, StringArray, StringBuilder, StructArray,
};
use datafusion::arrow::compute::cast as arrow_cast;
use datafusion::arrow::datatypes::{DataType, Field, TimeUnit};
use datafusion::common::config::ConfigOptions;
use datafusion::common::{exec_err, plan_err, DFSchema, DataFusionError, Result, ScalarValue};
use datafusion::logical_expr::{lit, Expr, ExprSchemable, ScalarUDF};

use crate::cast::Caster;
use crate::connect::catalog_string;
use crate::datetime::Zone;
use crate::options::{
    check_corrupt_record, item_type, mismatch, return_type_expr, sample, schema_argument,
    take_arguments, Options, TimeFormats, TimeReader,
};
use crate::udf::{function, Arg, Call};

/// The functions that plans have. Their last argument is a list of the names and values of the
/// options, and that of `from_csv` before it an empty list of the type to return.
pub fn csv_functions() -> Vec<Arc<ScalarUDF>> {
    vec![to_csv(), from_csv()]
}

fn to_csv() -> Arc<ScalarUDF> {
    static FUNCTION: LazyLock<Arc<ScalarUDF>> =
        LazyLock::new(|| function("to_csv", &[Arg::Any; 2], 0, |_| Ok(DataType::Utf8), write));
    Arc::clone(&FUNCTION)
}

fn from_csv() -> Arc<ScalarUDF> {
    static FUNCTION: LazyLock<Arc<ScalarUDF>> = LazyLock::new(|| {
        function(
            "from_csv",
            &[Arg::Any; 3],
            0,
            |args| item_type(&args[1]),
            read,
        )
    });
    Arc::clone(&FUNCTION)
}

/// Plans a call of `to_csv`, `from_csv` or `schema_of_csv`.
pub fn plan(
    name: &str,
    args: Vec<Expr>,
    schema: &DFSchema,
    config: &ConfigOptions,
) -> Result<Expr> {
    let least = if name == "from_csv" { 2 } else { 1 };
    let (args, map) = take_arguments(name, args, least)?;
    let given = args[0].get_type(schema)?;
    let options = Options::plan(map, config)?;
    let settings = Settings::new(&options)?;
    let mut args = args.into_iter();
    let value = args.next().expect("there is at least one argument");
    match name {
        "to_csv" => match given {
            DataType::Null => Ok(lit(ScalarValue::Utf8(None))),
            DataType::Struct(_) => Ok(to_csv().call(vec![value, options.to_expr()])),
            _ => mismatch(name, "a struct", &given),
        },
        "from_csv" => {
            if !(given.is_string() || given.is_null()) {
                return mismatch(name, "a string", &given);
            }
            let to = args.next().expect("there are two arguments");
            let to = checked_schema(&schema_argument(name, to, config)?, &settings)?;
            let value = value.cast_to(&DataType::Utf8, schema)?;
            Ok(from_csv().call(vec![value, return_type_expr(to)?, options.to_expr()]))
        }
        _ => {
            let text = sample(name, value, &given, config)?;
            let zone = config.execution.time_zone.as_ref().map(|z| z.as_str());
            Ok(lit(infer_schema(&text, &settings, zone)?))
        }
    }
}

/// `to`, if it is a type that `from_csv` can return.
fn checked_schema(to: &DataType, settings: &Settings) -> Result<DataType> {
    let DataType::Struct(fields) = to else {
        return plan_err!(
            "[INVALID_SCHEMA.NON_STRUCT_TYPE] The input schema is not a valid schema string. The \
             input expression should be evaluated to struct type, but got \"{}\". SQLSTATE: 42K07",
            catalog_string(to)
        );
    };
    check_corrupt_record(fields, &settings.corrupt_record)?;
    for field in fields {
        use DataType::*;
        let t = field.data_type();
        let is_read = t.is_numeric()
            || t.is_string()
            || matches!(t, Boolean | Binary | Date32 | Timestamp(..));
        if !is_read {
            return plan_err!(
                "[UNSUPPORTED_DATATYPE] Unsupported data type \"{}\". SQLSTATE: 0A000",
                catalog_string(t)
            );
        }
    }
    // A field that is declared as NOT NULL can be NULL in the result.
    let nullable = |f: &Arc<Field>| f.as_ref().clone().with_nullable(true);
    Ok(DataType::Struct(fields.iter().map(nullable).collect()))
}

/// The quotes and separators. A character that is turned off is `\0`, as in univocity.
#[derive(Debug)]
struct Dialect {
    separator: String,
    quote: char,
    escape: char,
    /// What the first character of a line that is a comment is.
    comment: Option<char>,
    quote_all: bool,
    escape_quotes: bool,
    /// For reading, and for writing.
    trim_start: (bool, bool),
    trim_end: (bool, bool),
    null_value: Option<String>,
    /// For reading, and for writing.
    empty_value: (String, String),
}

/// What the options say.
#[derive(Debug)]
struct Settings {
    dialect: Dialect,
    formats: TimeFormats,
    nan: String,
    positive_infinity: String,
    negative_infinity: String,
    fail_fast: bool,
    corrupt_record: String,
    prefer_date: bool,
}

impl Settings {
    fn new(options: &Options) -> Result<Self> {
        let character = |name: &str, default: char| {
            let Some(value) = options.get(name) else {
                return Ok(default);
            };
            let mut chars = value.chars();
            match (chars.next(), chars.next()) {
                (None, _) => Ok('\0'),
                (Some(c), None) => Ok(c),
                _ => plan_err!(
                    "[OPTION_VALUE_EXCEEDS_ONE_CHARACTER] The value of {name} cannot be more than \
                     one character, but got {value}. SQLSTATE: 22023"
                ),
            }
        };
        options.check_locale()?;
        let separator = options.get("sep").or_else(|| options.get("delimiter"));
        let separator = unescape(&separator.unwrap_or_else(|| ",".into()))?;
        let text = |name: &str, default: &str| options.text(name, default);
        let trim = |name: &str| {
            Ok::<_, DataFusionError>((options.flag(name, false)?, options.flag(name, true)?))
        };
        Ok(Self {
            dialect: Dialect {
                separator,
                quote: character("quote", '"')?,
                escape: character("escape", '\\')?,
                comment: match options.get("comment") {
                    Some(_) => Some(character("comment", '\0')?),
                    None => None,
                },
                quote_all: options.flag("quoteAll", false)?,
                escape_quotes: options.flag("escapeQuotes", true)?,
                trim_start: trim("ignoreLeadingWhiteSpace")?,
                trim_end: trim("ignoreTrailingWhiteSpace")?,
                null_value: options.get("nullValue"),
                empty_value: (text("emptyValue", ""), text("emptyValue", "\"\"")),
            },
            formats: TimeFormats::new(options)?,
            nan: text("nanValue", "NaN"),
            positive_infinity: text("positiveInf", "Inf"),
            negative_infinity: text("negativeInf", "-Inf"),
            fail_fast: options.fail_fast("from_csv")?,
            corrupt_record: options.corrupt_record(),
            prefer_date: options.flag("preferDate", true)?,
        })
    }
}

/// The separator that an option such as `\t` stands for.
fn unescape(text: &str) -> Result<String> {
    let mut out = String::new();
    let mut chars = text.chars();
    while let Some(c) = chars.next() {
        if c != '\\' || text.len() == 1 {
            out.push(c);
            continue;
        }
        out.push(match chars.next() {
            Some('t') => '\t',
            Some('r') => '\r',
            Some('b') => '\u{8}',
            Some('f') => '\u{c}',
            Some(c @ ('"' | '\'' | '\\')) => c,
            Some('u') if chars.as_str() == "0000" => {
                chars = "".chars();
                '\0'
            }
            _ => return plan_err!("Unsupported special character for delimiter: {text}"),
        });
    }
    if out.is_empty() {
        return plan_err!("Delimiter cannot be empty");
    }
    Ok(out)
}

fn is_space(c: char) -> bool {
    c <= ' '
}

impl Dialect {
    /// Writes a line. `None` if it is empty.
    fn write<'t>(
        &self,
        fields: impl Iterator<Item = Option<&'t str>>,
        out: &mut String,
    ) -> Option<()> {
        for (i, field) in fields.enumerate() {
            if i > 0 {
                out.push_str(&self.separator);
            }
            let is_null = field.is_none();
            let mut field = field.unwrap_or(self.null_value.as_deref().unwrap_or(""));
            // Which starts a comment for univocity, though not for Spark. A space before it is
            // enough, even one that is not written.
            let is_comment = i == 0 && field.starts_with(self.comment.unwrap_or('#'));
            if self.trim_start.1 {
                field = field.trim_start_matches(is_space);
            }
            if self.trim_end.1 {
                field = field.trim_end_matches(is_space);
            }
            if field.is_empty() && !is_null {
                out.push_str(&self.empty_value.1);
            } else if is_comment || self.needs_quotes(field) {
                self.write_quoted(field, out);
            } else {
                out.push_str(field);
            }
        }
        (!out.is_empty()).then_some(())
    }

    fn needs_quotes(&self, field: &str) -> bool {
        self.quote_all
            || field.starts_with(self.quote)
            || self.escape_quotes && field.contains(self.quote)
            || field.contains(['\n', '\r'])
            || field.contains(&self.separator)
    }

    fn write_quoted(&self, field: &str, out: &mut String) {
        out.push(self.quote);
        for c in field.chars() {
            if c == self.quote || c == self.escape {
                out.push(self.escape);
            }
            out.push(c);
        }
        out.push(self.quote);
    }

    /// The fields of a line. `None` stands for NULL.
    fn read(&self, line: &str) -> Vec<Option<String>> {
        let null = self.null_value.as_deref().unwrap_or("");
        let mut fields = vec![];
        let mut rest = line;
        loop {
            if self.trim_start.0 {
                rest = rest.trim_start_matches(is_space);
            }
            let quoted = rest.strip_prefix(self.quote);
            let quoted = quoted.filter(|r| self.quote != '\0' && !r.is_empty());
            let (field, after) = match quoted {
                Some(inner) => {
                    let (field, after) = self.read_quoted(inner);
                    let empty = field.is_empty().then(|| self.empty_value.0.clone());
                    (empty.unwrap_or(field), after)
                }
                None => {
                    let (field, after) = self.until_separator(rest);
                    let field = match self.trim_end.0 {
                        true => field.trim_end_matches(is_space),
                        false => field,
                    };
                    let field = if field.is_empty() { null } else { field };
                    (field.to_string(), after)
                }
            };
            fields.push((field != null).then_some(field));
            match after {
                Some(after) => rest = after,
                None => return fields,
            }
        }
    }

    /// What is before the next separator, and what is after it, if there is one.
    fn until_separator<'t>(&self, text: &'t str) -> (&'t str, Option<&'t str>) {
        match text.split_once(self.separator.as_str()) {
            Some((field, rest)) => (field, Some(rest)),
            None => (text, None),
        }
    }

    /// Reads a field from after its first quote.
    fn read_quoted<'t>(&self, text: &'t str) -> (String, Option<&'t str>) {
        let mut field = String::new();
        let mut rest = text;
        while let Some(c) = rest.chars().next() {
            rest = &rest[c.len_utf8()..];
            let next = rest.chars().next();
            if c == self.escape && c != '\0' {
                if let Some(next) = next.filter(|n| *n == self.quote || *n == self.escape) {
                    field.push(next);
                    rest = &rest[next.len_utf8()..];
                    continue;
                }
            }
            if c != self.quote {
                field.push(c);
                continue;
            }
            // Spaces can be between the quote and the separator.
            let (spaces, after) = self.until_separator(rest);
            if spaces.chars().all(is_space) {
                return (field, after);
            }
            // The quote is not the last one, so those so far were characters like any other.
            let mut raw = String::new();
            raw.extend([self.quote]);
            raw.push_str(&field);
            raw.push(self.quote);
            raw.push_str(spaces);
            return (raw, after);
        }
        (field, None)
    }
}

/// `to_csv(struct)`.
fn write(call: &Call) -> Result<ArrayRef> {
    if call.rows == 0 {
        return Ok(Arc::new(StringArray::new_null(0)));
    }
    let settings = Settings::new(&Options::of(call))?;
    let zone = settings.formats.zone(call.zone)?;
    let writer = Writer {
        settings: &settings,
        caster: Caster {
            // For decimals as Java's `BigDecimal` writes them.
            ansi: false,
            tolerant: false,
            zone: &zone,
        },
    };
    let rows = call.args[0].as_struct();
    let columns = rows.columns().iter().map(|c| writer.texts(c));
    let columns = columns.collect::<Result<Vec<_>>>()?;
    let mut out = StringBuilder::new();
    let mut line = String::new();
    for row in 0..call.rows {
        line.clear();
        let fields = columns
            .iter()
            .map(|c| (!c.is_null(row)).then(|| c.value(row)));
        let written = match rows.is_null(row) {
            true => None,
            false => settings.dialect.write(fields, &mut line),
        };
        out.append_option(written.map(|()| line.as_str()));
    }
    Ok(Arc::new(out.finish()))
}

struct Writer<'a> {
    settings: &'a Settings,
    caster: Caster<'a>,
}

impl Writer<'_> {
    /// The values as text, before any quotes.
    fn texts(&self, values: &ArrayRef) -> Result<StringArray> {
        use DataType::*;
        let write = |write: &dyn Fn(usize, &mut String) -> Result<()>| {
            let mut out = StringBuilder::new();
            let mut text = String::new();
            for row in 0..values.len() {
                if values.is_null(row) {
                    out.append_null();
                    continue;
                }
                text.clear();
                write(row, &mut text)?;
                out.append_value(&text);
            }
            Ok(out.finish())
        };
        if let Some(texts) = self.settings.formats.texts(values, self.caster.zone)? {
            return Ok(texts);
        }
        match values.data_type() {
            Binary => {
                let values = values.as_binary::<i32>();
                write(&|row, out| {
                    out.push('[');
                    for (i, byte) in values.value(row).iter().enumerate() {
                        let space = if i > 0 { " " } else { "" };
                        write!(out, "{space}{byte:02X}")?;
                    }
                    out.push(']');
                    Ok(())
                })
            }
            List(_) => {
                let lists = values.as_list::<i32>();
                let items = self.texts(lists.values())?;
                let offsets = lists.value_offsets();
                write(&|row, out| {
                    out.push('[');
                    let items = (offsets[row]..offsets[row + 1]).map(|i| (&items, i as usize));
                    self.write_items(items, out);
                    out.push(']');
                    Ok(())
                })
            }
            Struct(_) => {
                let fields = values.as_struct().columns().iter();
                let fields = fields.map(|f| self.texts(f));
                let fields = fields.collect::<Result<Vec<_>>>()?;
                write(&|row, out| {
                    out.push('{');
                    self.write_items(fields.iter().map(|f| (f, row)), out);
                    out.push('}');
                    Ok(())
                })
            }
            Map(..) => {
                let maps = values.as_map();
                let (keys, items) = (self.texts(maps.keys())?, self.texts(maps.values())?);
                let offsets = maps.value_offsets();
                write(&|row, out| {
                    out.push('{');
                    let start = offsets[row];
                    for i in start..offsets[row + 1] {
                        if i > start {
                            out.push_str(", ");
                        }
                        out.push_str(keys.value(i as usize));
                        out.push_str(" ->");
                        self.write_after_space(&items, i as usize, out);
                    }
                    out.push('}');
                    Ok(())
                })
            }
            _ => {
                let texts = self.caster.cast(values, &Utf8)?;
                Ok(texts.as_string::<i32>().clone())
            }
        }
    }

    /// Writes items with commas between them.
    fn write_items<'t>(
        &self,
        items: impl Iterator<Item = (&'t StringArray, usize)>,
        out: &mut String,
    ) {
        for (i, (texts, row)) in items.enumerate() {
            if i > 0 {
                out.push(',');
            }
            if i > 0 || texts.is_null(row) {
                self.write_after_space(texts, row, out);
            } else {
                out.push_str(texts.value(row));
            }
        }
    }

    /// Writes nothing for a NULL, not even the space, unless the options say what to write.
    fn write_after_space(&self, texts: &StringArray, row: usize, out: &mut String) {
        let text = match texts.is_null(row) {
            true => self.settings.dialect.null_value.as_deref(),
            false => Some(texts.value(row)),
        };
        if let Some(text) = text {
            out.push(' ');
            out.push_str(text);
        }
    }
}

/// `from_csv(text)`.
fn read(call: &Call) -> Result<ArrayRef> {
    let DataType::Struct(fields) = call.return_type else {
        return plan_err!("from_csv returns a struct");
    };
    if call.rows == 0 {
        return Ok(new_null_array(call.return_type, 0));
    }
    let settings = Settings::new(&Options::of(call))?;
    let lines = call.args[0].as_string::<i32>();
    let is_corrupt = |name: &String| *name == settings.corrupt_record;
    let width = fields.iter().filter(|f| !is_corrupt(f.name())).count();

    let mut columns: Vec<StringBuilder> = (0..width).map(|_| StringBuilder::new()).collect();
    let mut malformed = vec![false; call.rows];
    for (row, malformed) in malformed.iter_mut().enumerate() {
        let line = if lines.is_null(row) {
            ""
        } else {
            lines.value(row)
        };
        let is_comment = settings
            .dialect
            .comment
            .is_some_and(|c| line.starts_with(c) && c != '\0');
        let mut tokens = vec![];
        if line.is_empty() || is_comment {
            // These have no fields, but Spark has no corrupt record for them either.
            if settings.fail_fast && !lines.is_null(row) {
                return malformed_record(line);
            }
        } else {
            tokens = settings.dialect.read(line);
            *malformed = tokens.len() != width;
        }
        for (i, column) in columns.iter_mut().enumerate() {
            column.append_option(tokens.get(i).cloned().flatten());
        }
    }

    let mut texts = columns.iter_mut();
    let mut read = vec![];
    for field in fields {
        if is_corrupt(field.name()) {
            read.push(None);
            continue;
        }
        let texts = texts.next().expect("there is one for each field").finish();
        let values = settings.convert(&texts, field.data_type(), call.zone)?;
        for (row, malformed) in malformed.iter_mut().enumerate() {
            *malformed |= values.is_null(row) && !texts.is_null(row);
        }
        read.push(Some(values));
    }
    if settings.fail_fast {
        if let Some(row) = malformed.iter().position(|m| *m) {
            return malformed_record(lines.value(row));
        }
    }
    let corrupt = lines.iter().zip(&malformed);
    let corrupt: StringArray = corrupt.map(|(l, bad)| l.filter(|_| *bad)).collect();
    let corrupt: ArrayRef = Arc::new(corrupt);
    let read = read
        .into_iter()
        .map(|c| c.unwrap_or_else(|| Arc::clone(&corrupt)));
    let structs = StructArray::try_new(fields.clone(), read.collect(), lines.nulls().cloned())?;
    Ok(Arc::new(structs))
}

fn malformed_record<T>(line: &str) -> Result<T> {
    exec_err!(
        "[MALFORMED_RECORD_IN_PARSING.WITHOUT_SUGGESTION] Malformed records are detected in record \
         parsing: {line}. Parse Mode: FAILFAST. To process malformed records as null result, try \
         setting the option 'mode' as 'PERMISSIVE'. SQLSTATE: 22023"
    )
}

impl Settings {
    /// The values that the texts have as `to`, and NULL for those that are not of that type.
    fn convert(&self, texts: &StringArray, to: &DataType, zone: Option<&str>) -> Result<ArrayRef> {
        use DataType::*;
        let has_space = |t: &str| t.starts_with(is_space) || t.ends_with(is_space);
        // Spark casts with other rules than it reads CSV with, so this leaves out what only a cast
        // takes, and rewrites what only CSV has.
        let edited: Option<StringArray> = match to {
            Int8 | Int16 | Int32 | Int64 => Some(keep(texts, |t| !has_space(t))),
            Boolean => Some(keep(texts, |t| {
                t.eq_ignore_ascii_case("true") || t.eq_ignore_ascii_case("false")
            })),
            Decimal128(..) => {
                let texts = keep(texts, |t| !has_space(t));
                let texts = texts.iter();
                Some(texts.map(|t| t.map(|t| t.replace(',', ""))).collect())
            }
            Float32 | Float64 => {
                let texts = texts.iter();
                Some(texts.map(|t| t.and_then(|t| self.float_text(t))).collect())
            }
            _ => None,
        };
        let texts = edited.as_ref().unwrap_or(texts);
        if let Date32 | Timestamp(..) = to {
            let mut reader = TimeReader::try_new(&self.formats, zone)?;
            let read = |t: Option<&str>| t.map_or(Ok(None), |t| reader.read(t, to));
            let values = texts.iter().map(read).collect::<Result<Int64Array>>()?;
            return Ok(match to {
                Date32 => arrow_cast(&arrow_cast(&values, &Int32)?, to)?,
                _ => arrow_cast(&values, to)?,
            });
        }
        let texts: ArrayRef = Arc::new(texts.clone());
        let caster = Caster {
            ansi: true,
            tolerant: true,
            zone: &Zone::parse(zone)?,
        };
        caster.cast(&texts, to)
    }

    /// `text` as a cast to a floating point type takes it.
    fn float_text(&self, text: &str) -> Option<String> {
        if text == self.nan {
            return Some("NaN".into());
        }
        if text == self.positive_infinity {
            return Some("Infinity".into());
        }
        if text == self.negative_infinity {
            return Some("-Infinity".into());
        }
        // A cast takes these in any case.
        let number = text.trim_matches(is_space).trim_start_matches(['+', '-']);
        let is_name = number.starts_with(|c: char| c.is_ascii_alphabetic());
        (!is_name || matches!(number, "NaN" | "Infinity")).then(|| text.to_string())
    }
}

fn keep(texts: &StringArray, valid: impl Fn(&str) -> bool) -> StringArray {
    texts.iter().map(|t| t.filter(|t| valid(t))).collect()
}

/// The type of a struct for `line`, in DDL.
fn infer_schema(line: &str, settings: &Settings, zone: Option<&str>) -> Result<String> {
    if line.is_empty() {
        return exec_err!("schema_of_csv cannot infer the schema of an empty string");
    }
    let fields = settings.dialect.read(line);
    let mut types = vec![];
    for (i, field) in fields.iter().enumerate() {
        let t = match field {
            Some(text) => infer(text, settings, zone)?,
            None => DataType::Utf8,
        };
        types.push(format!("_c{i}: {}", catalog_string(&t).to_uppercase()));
    }
    Ok(format!("STRUCT<{}>", types.join(", ")))
}

/// The first type, in the order of Spark, that `text` is a value of.
fn infer(text: &str, settings: &Settings, zone: Option<&str>) -> Result<DataType> {
    use DataType::*;
    let texts = StringArray::from(vec![text]);
    let is =
        |t: &DataType| Ok::<_, DataFusionError>(settings.convert(&texts, t, zone)?.is_valid(0));
    for t in [Int32, Int64] {
        if is(&t)? {
            return Ok(t);
        }
    }
    let digits = text.trim_start_matches(['+', '-']);
    let significant = digits.trim_start_matches('0').len();
    if digits.bytes().all(|b| b.is_ascii_digit()) && (1..=38).contains(&significant) {
        return Ok(Decimal128(significant as u8, 0));
    }
    if is(&Float64)? {
        return Ok(Float64);
    }
    // Without a pattern, a date has all of its digits here.
    let is_date = settings.formats.date.is_some() || text.len() == 10 && text.as_bytes()[4] == b'-';
    if settings.prefer_date && is_date && is(&Date32)? {
        return Ok(Date32);
    }
    let timestamp = Timestamp(TimeUnit::Microsecond, Some("UTC".into()));
    for t in [timestamp, Boolean] {
        if is(&t)? {
            return Ok(t);
        }
    }
    Ok(Utf8)
}
