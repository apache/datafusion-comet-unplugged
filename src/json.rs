// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! `from_json`, `to_json`, `schema_of_json`, `json_tuple`, `json_object_keys` and
//! `json_array_length`.

use std::cmp::Ordering;
use std::sync::{Arc, LazyLock};

use base64::engine::general_purpose::STANDARD as BASE64;
use base64::Engine;
use datafusion::arrow::array::{
    Array, ArrayRef, ArrowPrimitiveType, AsArray, BinaryArray, BooleanArray, Decimal128Array,
    Int32Array, ListArray, ListBuilder, MapArray, NullArray, PrimitiveArray, StringArray,
    StringBuilder, StructArray,
};
use datafusion::arrow::buffer::{NullBuffer, OffsetBuffer};
use datafusion::arrow::compute::cast as arrow_cast;
use datafusion::arrow::datatypes::{
    DataType, Date32Type, Field, FieldRef, Fields, Float32Type, Float64Type, Int16Type, Int32Type,
    Int64Type, Int8Type, IntervalUnit, IntervalYearMonthType, TimeUnit, TimestampMicrosecondType,
};
use datafusion::common::config::{ConfigExtension, ConfigOptions};
use datafusion::common::{
    exec_err, extensions_options, internal_err, plan_err, DFSchema, DataFusionError, Result,
    ScalarValue,
};
use datafusion::logical_expr::{lit, Expr, ExprSchemable, ScalarUDF};

use crate::cast::{parse_decimal, Caster};
use crate::connect::catalog_string;
use crate::jackson::{self, Features, Malformed, Parser, Token};
use crate::options::{
    check_corrupt_record, item_type, mismatch, return_type_expr, sample, schema_argument,
    take_arguments, Options, TimeFormats, TimeReader,
};
use crate::udf::{function, Arg, Call};

extensions_options! {
    /// Spark's settings of JSON that planning needs.
    pub struct JsonOptions {
        /// `spark.sql.jsonGenerator.ignoreNullFields`
        pub ignore_null_fields: bool, default = true
    }
}

impl ConfigExtension for JsonOptions {
    const PREFIX: &'static str = "comet_json";
}

/// The functions that plans have. The last argument of those that take options is a list of their
/// names and values, and a function that returns a type of the query's choice has an empty list of
/// that type before it.
pub fn json_functions() -> Vec<Arc<ScalarUDF>> {
    vec![
        to_json(),
        from_json(),
        json_tuple(),
        json_object_keys(),
        json_array_length(),
    ]
}

macro_rules! functions {
    ($($name:ident, $args:expr, $returns:expr, $invoke:expr;)*) => {$(
        fn $name() -> Arc<ScalarUDF> {
            static FUNCTION: LazyLock<Arc<ScalarUDF>> =
                LazyLock::new(|| function(stringify!($name), $args, 0, $returns, $invoke));
            Arc::clone(&FUNCTION)
        }
    )*};
}

functions! {
    to_json, &[Arg::Any; 2], |_| Ok(DataType::Utf8), write;
    from_json, &[Arg::Any; 3], |args| item_type(&args[1]), read;
    json_tuple, &[Arg::Any; 3], |args| Ok(args[2].clone()), tuples;
    json_object_keys, &[Arg::Text], |_| Ok(DataType::new_list(DataType::Utf8, true)), keys;
    json_array_length, &[Arg::Text], |_| Ok(DataType::Int32), lengths;
}

/// Plans a call of a function of this module other than `json_tuple`, which is a generator.
pub fn plan(
    name: &str,
    args: Vec<Expr>,
    schema: &DFSchema,
    config: &ConfigOptions,
) -> Result<Expr> {
    if let "json_object_keys" | "json_array_length" = name {
        let [value] = args.as_slice() else {
            return plan_err!(
                "[WRONG_NUM_ARGS.WITHOUT_SUGGESTION] The `{name}` requires 1 parameters but the \
                 actual number is {}. SQLSTATE: 42605",
                args.len()
            );
        };
        let given = value.get_type(schema)?;
        if !(given.is_string() || given.is_null()) {
            return mismatch(name, "a string", &given);
        }
        let function = match name {
            "json_object_keys" => json_object_keys(),
            _ => json_array_length(),
        };
        return Ok(function.call(args));
    }
    let least = if name == "from_json" { 2 } else { 1 };
    let (args, map) = take_arguments(name, args, least)?;
    let given = args[0].get_type(schema)?;
    let mut options = Options::plan(map, config)?;
    let mut args = args.into_iter();
    let value = args.next().expect("there is at least one argument");
    match name {
        "to_json" => {
            if given.is_null() {
                return Ok(lit(ScalarValue::Utf8(None)));
            }
            if !matches!(
                given,
                DataType::Struct(_) | DataType::List(_) | DataType::Map(..)
            ) {
                return plan_err!(
                    "[DATATYPE_MISMATCH.INVALID_JSON_SCHEMA] Cannot resolve `to_json` due to data \
                     type mismatch: Input schema \"{}\" must be a struct, an array, a map or a \
                     variant. SQLSTATE: 42K09",
                    catalog_string(&given)
                );
            }
            check_keys(&given)?;
            let settings = config.extensions.get::<JsonOptions>();
            if settings.is_some_and(|s| !s.ignore_null_fields) {
                options.set_default("ignoreNullFields", "false");
            }
            WriteSettings::new(&options)?;
            Ok(to_json().call(vec![value, options.to_expr()]))
        }
        "from_json" => {
            if !(given.is_string() || given.is_null()) {
                return mismatch(name, "a string", &given);
            }
            let to = args.next().expect("there are two arguments");
            let to = schema_argument(name, to, config)?;
            let settings = ReadSettings::new(&options)?;
            let to = match &to {
                DataType::Struct(fields) => {
                    check_corrupt_record(fields, &settings.corrupt_record)?;
                    readable(&to)?
                }
                DataType::List(_) | DataType::Map(..) => readable(&to)?,
                _ => {
                    return plan_err!(
                        "[DATATYPE_MISMATCH.INVALID_JSON_SCHEMA] Cannot resolve `from_json` due to \
                         data type mismatch: Input schema \"{}\" must be a struct, an array, a map \
                         or a variant. SQLSTATE: 42K09",
                        catalog_string(&to)
                    )
                }
            };
            let value = value.cast_to(&DataType::Utf8, schema)?;
            Ok(from_json().call(vec![value, return_type_expr(to)?, options.to_expr()]))
        }
        _ => {
            let text = sample(name, value, &given, config)?;
            let zone = config.execution.time_zone.as_ref().map(|z| z.as_str());
            Ok(lit(infer_schema(&text, &options, zone)?))
        }
    }
}

/// `to`, with fields that can all be NULL, if it is a type that `from_json` can return.
fn readable(to: &DataType) -> Result<DataType> {
    use DataType::*;
    let field = |f: &FieldRef| {
        let to = readable(f.data_type())?;
        let field = f.as_ref().clone().with_data_type(to);
        Ok::<_, DataFusionError>(Arc::new(field.with_nullable(true)))
    };
    Ok(match to {
        Struct(fields) => Struct(fields.iter().map(field).collect::<Result<Fields>>()?),
        List(item) => List(field(item)?),
        Map(entries, sorted) => {
            let (key, value) = entry_types(entries)?;
            if !key.data_type().is_string() {
                return plan_err!(
                    "[DATATYPE_MISMATCH.INVALID_JSON_MAP_KEY_TYPE] Input schema \"{}\" can only \
                     contain STRING as a key type for a MAP. SQLSTATE: 42K09",
                    catalog_string(to)
                );
            }
            let entry = Struct(vec![Arc::clone(key), field(value)?].into());
            let entries = entries.as_ref().clone().with_data_type(entry);
            Map(Arc::new(entries), *sorted)
        }
        Null | Boolean | Int8 | Int16 | Int32 | Int64 | Float32 | Float64 => to.clone(),
        Decimal128(..) | Utf8 | Binary | Date32 | Timestamp(..) => to.clone(),
        _ => {
            return plan_err!(
                "[UNSUPPORTED_DATATYPE] from_json does not read \"{}\". SQLSTATE: 0A000",
                catalog_string(to)
            )
        }
    })
}

/// The fields of the keys and values of a map.
fn entry_types(entries: &Field) -> Result<(&FieldRef, &FieldRef)> {
    match entries.data_type() {
        DataType::Struct(fields) if fields.len() == 2 => Ok((&fields[0], &fields[1])),
        other => internal_err!("the entries of a map are {other}"),
    }
}

/// What the options say about reading.
struct ReadSettings {
    features: Features,
    formats: TimeFormats,
    fail_fast: bool,
    corrupt_record: String,
}

impl ReadSettings {
    fn new(options: &Options) -> Result<Self> {
        options.check_locale()?;
        Ok(Self {
            features: features(options)?,
            formats: TimeFormats::new(options)?,
            fail_fast: options.fail_fast("from_json")?,
            corrupt_record: options.corrupt_record(),
        })
    }
}

fn features(options: &Options) -> Result<Features> {
    Ok(Features {
        comments: options.flag("allowComments", false)?,
        unquoted_names: options.flag("allowUnquotedFieldNames", false)?,
        single_quotes: options.flag("allowSingleQuotes", true)?,
        leading_zeros: options.flag("allowNumericLeadingZeros", false)?,
        non_numeric_numbers: options.flag("allowNonNumericNumbers", true)?,
        any_escape: options.flag("allowBackslashEscapingAnyCharacter", false)?,
        control_characters: options.flag("allowUnquotedControlChars", false)?,
    })
}

/// A value that was read. The type that it is read as says what it is.
#[derive(Debug, Clone)]
enum Value {
    Null,
    Boolean(bool),
    /// An integer, a date or a timestamp.
    Integer(i64),
    Decimal(i128),
    Float(f64),
    Text(String),
    Binary(Vec<u8>),
    List(Vec<Value>),
    /// The fields in the order of the type.
    Struct(Vec<Value>),
    Map(Vec<(String, Value)>),
}

/// What came of reading a value in JSON that is well-formed.
enum Outcome {
    Whole(Value),
    /// There are NULLs in place of what is not of its type.
    Partial(Value),
    /// The value is not of the type.
    Mismatch,
}

enum Stop {
    Malformed,
    Error(DataFusionError),
}

impl From<Malformed> for Stop {
    fn from(_: Malformed) -> Self {
        Stop::Malformed
    }
}

impl From<DataFusionError> for Stop {
    fn from(e: DataFusionError) -> Self {
        Stop::Error(e)
    }
}

struct Reader<'a> {
    settings: &'a ReadSettings,
    times: TimeReader<'a>,
}

impl Reader<'_> {
    /// Reads the JSON of a row, and whether all of it was as it should be.
    fn row(&mut self, text: &str, to: &DataType) -> Result<(Value, bool)> {
        let mut parser = Parser::with_features(text, self.settings.features);
        if parser.at_end() {
            return Ok((Value::Null, true));
        }
        let nulls = || match to {
            DataType::Struct(fields) => Value::Struct(vec![Value::Null; fields.len()]),
            _ => Value::Null,
        };
        Ok(match self.root(&mut parser, to) {
            Ok(Outcome::Whole(value)) => (value, true),
            Ok(Outcome::Partial(value)) => (value, false),
            Ok(Outcome::Mismatch) | Err(Stop::Malformed) => (nulls(), false),
            Err(Stop::Error(e)) => return Err(e),
        })
    }

    fn root(&mut self, parser: &mut Parser, to: &DataType) -> std::result::Result<Outcome, Stop> {
        let token = parser.next()?;
        Ok(match (to, token) {
            (DataType::Struct(_), Token::Null) => Outcome::Mismatch,
            (DataType::Struct(fields), _) => {
                // The text of the record is put into this one, whatever the JSON has for it.
                let corrupt = &self.settings.corrupt_record;
                let corrupt = fields.iter().position(|f| f.name() == corrupt);
                self.object(parser, fields, corrupt)?
            }
            // One object is an array of one.
            (DataType::List(item), Token::StartObject)
                if matches!(item.data_type(), DataType::Struct(_)) =>
            {
                match self.value(parser, item.data_type())? {
                    Outcome::Whole(value) => Outcome::Whole(Value::List(vec![value])),
                    Outcome::Partial(value) => Outcome::Partial(Value::List(vec![value])),
                    Outcome::Mismatch => Outcome::Mismatch,
                }
            }
            _ => self.value(parser, to)?,
        })
    }

    /// Reads the value that starts at the current token, and moves to the end of it.
    fn value(&mut self, parser: &mut Parser, to: &DataType) -> std::result::Result<Outcome, Stop> {
        let token = parser.token().ok_or(Malformed)?;
        let nested = matches!(token, Token::StartObject | Token::StartArray);
        let depth = parser.depth() - usize::from(nested);
        let outcome = match (to, token) {
            (_, Token::Null) => Outcome::Whole(Value::Null),
            (DataType::Null, _) => Outcome::Whole(Value::Null),
            (DataType::Struct(fields), _) => self.object(parser, fields, None)?,
            (DataType::List(item), Token::StartArray) => self.array(parser, item.data_type())?,
            (DataType::Map(entries, _), Token::StartObject) => {
                let (_, value) = entry_types(entries)?;
                self.map(parser, value.data_type())?
            }
            (DataType::Utf8, Token::String(text)) => {
                Outcome::Whole(Value::Text(text.decode().into_owned()))
            }
            (DataType::Utf8, _) => {
                let mut text = String::new();
                jackson::copy(parser, &mut text)?;
                Outcome::Whole(Value::Text(text))
            }
            _ => match self.simple(token, to)? {
                Some(value) => Outcome::Whole(value),
                None => Outcome::Mismatch,
            },
        };
        // What is left of a value that is not of the type has to be JSON too.
        while parser.depth() > depth {
            parser.next()?;
        }
        Ok(outcome)
    }

    fn object(
        &mut self,
        parser: &mut Parser,
        fields: &Fields,
        skip: Option<usize>,
    ) -> std::result::Result<Outcome, Stop> {
        if parser.token() != Some(Token::StartObject) {
            return Ok(Outcome::Mismatch);
        }
        let mut values = vec![Value::Null; fields.len()];
        let mut whole = true;
        while let Token::Field(name) = parser.next()? {
            parser.next()?;
            // Of fields with the same name, the last one gets the value.
            let index = fields.iter().rposition(|f| name.is(f.name()));
            let Some(index) = index.filter(|i| Some(*i) != skip) else {
                parser.skip_children()?;
                continue;
            };
            match self.value(parser, fields[index].data_type())? {
                Outcome::Whole(value) => values[index] = value,
                Outcome::Partial(value) => {
                    values[index] = value;
                    whole = false;
                }
                Outcome::Mismatch => whole = false,
            }
        }
        let value = Value::Struct(values);
        Ok(match whole {
            true => Outcome::Whole(value),
            false => Outcome::Partial(value),
        })
    }

    fn array(
        &mut self,
        parser: &mut Parser,
        item: &DataType,
    ) -> std::result::Result<Outcome, Stop> {
        let mut items = vec![];
        let mut whole = true;
        while parser.next()? != Token::EndArray {
            match self.value(parser, item)? {
                Outcome::Whole(value) => items.push(value),
                Outcome::Partial(value) => {
                    items.push(value);
                    whole = false;
                }
                Outcome::Mismatch => return Ok(Outcome::Mismatch),
            }
        }
        let value = Value::List(items);
        Ok(match whole {
            true => Outcome::Whole(value),
            false => Outcome::Partial(value),
        })
    }

    fn map(&mut self, parser: &mut Parser, value: &DataType) -> std::result::Result<Outcome, Stop> {
        let mut entries = vec![];
        let mut whole = true;
        while let Token::Field(name) = parser.next()? {
            parser.next()?;
            let value = match self.value(parser, value)? {
                Outcome::Whole(value) => value,
                Outcome::Partial(value) => {
                    whole = false;
                    value
                }
                Outcome::Mismatch => return Ok(Outcome::Mismatch),
            };
            entries.push((name.decode().into_owned(), value));
        }
        let value = Value::Map(entries);
        Ok(match whole {
            true => Outcome::Whole(value),
            false => Outcome::Partial(value),
        })
    }

    /// The value of a token as a type that is not nested. `None` if it is not of that type.
    fn simple(&mut self, token: Token, to: &DataType) -> Result<Option<Value>> {
        use DataType::*;
        let integer = |text: &str, min: i64, max: i64| {
            let value = text.parse().ok();
            value.filter(|v| (min..=max).contains(v))
        };
        Ok(match (to, token) {
            (Boolean, Token::True) => Some(Value::Boolean(true)),
            (Boolean, Token::False) => Some(Value::Boolean(false)),
            // Jackson also takes the bytes that have no sign.
            (Int8, Token::Integer(text)) => {
                integer(text, -128, 255).map(|v| Value::Integer(i64::from(v as i8)))
            }
            (Int16, Token::Integer(text)) => {
                integer(text, i16::MIN.into(), i16::MAX.into()).map(Value::Integer)
            }
            (Int32, Token::Integer(text)) => {
                integer(text, i32::MIN.into(), i32::MAX.into()).map(Value::Integer)
            }
            (Int64, Token::Integer(text)) => integer(text, i64::MIN, i64::MAX).map(Value::Integer),
            (Float32, Token::Integer(text) | Token::Float(text)) => {
                let value = text.parse::<f32>().ok();
                value.map(|v| Value::Float(v.into()))
            }
            (Float64, Token::Integer(text) | Token::Float(text)) => {
                text.parse().ok().map(Value::Float)
            }
            (Float32 | Float64, Token::NonNumeric(text)) => {
                jackson::non_numeric(text).map(Value::Float)
            }
            (Float32 | Float64, Token::String(text))
                if self.settings.features.non_numeric_numbers =>
            {
                jackson::non_numeric(&text.decode()).map(Value::Float)
            }
            (Decimal128(p, s), Token::Integer(text) | Token::Float(text)) => {
                parse_decimal(text, *p, *s).ok().map(Value::Decimal)
            }
            (Decimal128(p, s), Token::String(text)) => {
                let text = text.decode().replace(',', "");
                let has_space = text.contains(|c: char| c <= ' ');
                let value = parse_decimal(&text, *p, *s).ok();
                value.filter(|_| !has_space).map(Value::Decimal)
            }
            (Date32 | Timestamp(..), Token::String(text)) => {
                self.times.read(&text.decode(), to)?.map(Value::Integer)
            }
            // Seconds since 1970.
            (Timestamp(_, Some(_)), Token::Integer(text)) => {
                let seconds = text.parse::<i64>().ok();
                let micros = seconds.and_then(|s| s.checked_mul(1_000_000));
                micros.map(Value::Integer)
            }
            (Binary, Token::String(text)) => BASE64
                .decode(text.decode().as_bytes())
                .ok()
                .map(Value::Binary),
            _ => None,
        })
    }
}

/// `from_json(text)`.
fn read(call: &Call) -> Result<ArrayRef> {
    let to = call.return_type;
    if call.rows == 0 {
        return build(vec![], to);
    }
    let settings = ReadSettings::new(&Options::of(call))?;
    let mut reader = Reader {
        times: TimeReader::try_new(&settings.formats, call.zone)?,
        settings: &settings,
    };
    let corrupt = match to {
        DataType::Struct(fields) => fields
            .iter()
            .position(|f| f.name() == &settings.corrupt_record),
        _ => None,
    };
    let texts = call.args[0].as_string::<i32>();
    let mut rows = Vec::with_capacity(call.rows);
    for text in texts {
        let Some(text) = text else {
            rows.push(Value::Null);
            continue;
        };
        let (mut row, whole) = reader.row(text, to)?;
        if !whole && settings.fail_fast {
            return exec_err!(
                "[MALFORMED_RECORD_IN_PARSING.WITHOUT_SUGGESTION] Malformed records are detected \
                 in record parsing: {text}. Parse Mode: FAILFAST. To process malformed records as \
                 null result, try setting the option 'mode' as 'PERMISSIVE'. SQLSTATE: 22023"
            );
        }
        if let (Value::Struct(fields), Some(corrupt), false) = (&mut row, corrupt, whole) {
            fields[corrupt] = Value::Text(text.to_string());
        }
        rows.push(row);
    }
    build(rows, to)
}

/// An array of `values`, which are those of the type `to`.
fn build(values: Vec<Value>, to: &DataType) -> Result<ArrayRef> {
    use DataType::*;
    fn primitives<T: ArrowPrimitiveType>(
        values: Vec<Value>,
        native: impl Fn(i64) -> T::Native,
    ) -> PrimitiveArray<T> {
        let native = |v| match v {
            Value::Integer(v) => Some(native(v)),
            _ => None,
        };
        values.into_iter().map(native).collect()
    }
    let float = |v: &Value| match v {
        Value::Float(v) => Some(*v),
        _ => None,
    };
    let lengths_of = |values: &[Value]| {
        let length = |v: &Value| match v {
            Value::List(items) => items.len(),
            Value::Map(entries) => entries.len(),
            _ => 0,
        };
        OffsetBuffer::from_lengths(values.iter().map(length))
    };
    let nulls: NullBuffer = values.iter().map(|v| !matches!(v, Value::Null)).collect();
    Ok(match to {
        Null => Arc::new(NullArray::new(values.len())),
        Boolean => {
            let value = |v| match v {
                Value::Boolean(v) => Some(v),
                _ => None,
            };
            Arc::new(values.into_iter().map(value).collect::<BooleanArray>())
        }
        Int8 => Arc::new(primitives::<Int8Type>(values, |v| v as i8)),
        Int16 => Arc::new(primitives::<Int16Type>(values, |v| v as i16)),
        Int32 => Arc::new(primitives::<Int32Type>(values, |v| v as i32)),
        Int64 => Arc::new(primitives::<Int64Type>(values, |v| v)),
        Date32 => Arc::new(primitives::<Date32Type>(values, |v| v as i32)),
        Timestamp(_, zone) => {
            let times = primitives::<TimestampMicrosecondType>(values, |v| v);
            Arc::new(times.with_timezone_opt(zone.clone()))
        }
        Float32 => {
            let values = values.iter().map(|v| float(v).map(|v| v as f32));
            Arc::new(values.collect::<PrimitiveArray<Float32Type>>())
        }
        Float64 => {
            let values = values.iter().map(float);
            Arc::new(values.collect::<PrimitiveArray<Float64Type>>())
        }
        Decimal128(p, s) => {
            let value = |v| match v {
                Value::Decimal(v) => Some(v),
                _ => None,
            };
            let values = values.into_iter().map(value).collect::<Decimal128Array>();
            Arc::new(values.with_precision_and_scale(*p, *s)?)
        }
        Utf8 => {
            let value = |v| match v {
                Value::Text(v) => Some(v),
                _ => None,
            };
            Arc::new(values.into_iter().map(value).collect::<StringArray>())
        }
        Binary => {
            let value = |v| match v {
                Value::Binary(v) => Some(v),
                _ => None,
            };
            Arc::new(values.into_iter().map(value).collect::<BinaryArray>())
        }
        List(item) => {
            let offsets = lengths_of(&values);
            let items = values.into_iter().flat_map(|v| match v {
                Value::List(items) => items,
                _ => vec![],
            });
            let items = build(items.collect(), item.data_type())?;
            Arc::new(ListArray::try_new(
                Arc::clone(item),
                offsets,
                items,
                Some(nulls),
            )?)
        }
        Map(field, sorted) => {
            let (_, value) = entry_types(field)?;
            let Struct(fields) = field.data_type() else {
                return internal_err!("the entries of a map are structs");
            };
            let offsets = lengths_of(&values);
            let entries = values.into_iter().flat_map(|v| match v {
                Value::Map(entries) => entries,
                _ => vec![],
            });
            let (keys, values): (Vec<String>, Vec<Value>) = entries.unzip();
            let keys: ArrayRef = Arc::new(StringArray::from(keys));
            let values = build(values, value.data_type())?;
            let entries = StructArray::try_new(fields.clone(), vec![keys, values], None)?;
            Arc::new(MapArray::try_new(
                Arc::clone(field),
                offsets,
                entries,
                Some(nulls),
                *sorted,
            )?)
        }
        Struct(fields) => {
            let rows = values.len();
            let mut columns = vec![Vec::with_capacity(rows); fields.len()];
            for value in values {
                let mut items = match value {
                    Value::Struct(items) => items.into_iter(),
                    _ => vec![].into_iter(),
                };
                for column in &mut columns {
                    column.push(items.next().unwrap_or(Value::Null));
                }
            }
            let columns = columns.into_iter().zip(fields.iter());
            let columns = columns.map(|(c, f)| build(c, f.data_type()));
            let columns = columns.collect::<Result<Vec<_>>>()?;
            Arc::new(StructArray::try_new_with_length(
                fields.clone(),
                columns,
                Some(nulls),
                rows,
            )?)
        }
        other => return internal_err!("from_json does not return {other}"),
    })
}

/// Checks that Spark writes the keys of the maps in `t` the same each time, which it does not for
/// those that have no text but the address of an object.
fn check_keys(t: &DataType) -> Result<()> {
    match t {
        DataType::Struct(fields) => fields.iter().try_for_each(|f| check_keys(f.data_type())),
        DataType::List(item) => check_keys(item.data_type()),
        DataType::Map(entries, _) => {
            let (key, value) = entry_types(entries)?;
            let key = key.data_type();
            if key.is_nested() || key.is_binary() {
                return plan_err!(
                    "to_json does not support maps with keys of the type {}",
                    catalog_string(key)
                );
            }
            check_keys(value.data_type())
        }
        _ => Ok(()),
    }
}

/// What the options say about writing.
struct WriteSettings {
    formats: TimeFormats,
    ignore_null_fields: bool,
    pretty: bool,
    only_ascii: bool,
}

impl WriteSettings {
    fn new(options: &Options) -> Result<Self> {
        Ok(Self {
            formats: TimeFormats::new(options)?,
            ignore_null_fields: options.flag("ignoreNullFields", true)?,
            pretty: options.flag("pretty", false)?,
            only_ascii: options.flag("writeNonAsciiCharacterAsCodePoint", false)?,
        })
    }
}

/// Values of which those that are not nested have their texts.
enum Texts {
    /// Numbers and booleans.
    Plain(StringArray),
    /// Floating point numbers, some of which are strings in JSON.
    Float(StringArray),
    Quoted(StringArray),
    List(ListArray, Box<Texts>),
    Struct(StructArray, Vec<Texts>),
    Map(MapArray, StringArray, Box<Texts>),
    Null,
}

impl Texts {
    fn is_null(&self, row: usize) -> bool {
        match self {
            Texts::Plain(texts) | Texts::Float(texts) | Texts::Quoted(texts) => texts.is_null(row),
            Texts::List(list, _) => list.is_null(row),
            Texts::Struct(values, _) => values.is_null(row),
            Texts::Map(map, ..) => map.is_null(row),
            Texts::Null => true,
        }
    }
}

/// `to_json(value)`.
fn write(call: &Call) -> Result<ArrayRef> {
    if call.rows == 0 {
        return Ok(Arc::new(StringArray::new_null(0)));
    }
    let settings = WriteSettings::new(&Options::of(call))?;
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
    let values = writer.texts(&call.args[0])?;
    let mut out = StringBuilder::new();
    let mut json = String::new();
    for row in 0..call.rows {
        if values.is_null(row) {
            out.append_null();
            continue;
        }
        json.clear();
        writer.write(&values, row, 0, &mut json);
        out.append_value(&json);
    }
    Ok(Arc::new(out.finish()))
}

struct Writer<'a> {
    settings: &'a WriteSettings,
    caster: Caster<'a>,
}

impl Writer<'_> {
    fn cast(&self, values: &ArrayRef) -> Result<StringArray> {
        let texts = self.caster.cast(values, &DataType::Utf8)?;
        Ok(texts.as_string::<i32>().clone())
    }

    fn texts(&self, values: &ArrayRef) -> Result<Texts> {
        use DataType::*;
        if let Some(texts) = self.settings.formats.texts(values, self.caster.zone)? {
            return Ok(Texts::Quoted(texts));
        }
        Ok(match values.data_type() {
            Null => Texts::Null,
            Float32 | Float64 => Texts::Float(self.cast(values)?),
            Boolean => Texts::Plain(self.cast(values)?),
            t if t.is_numeric() => Texts::Plain(self.cast(values)?),
            Binary => {
                let values = values.as_binary::<i32>().iter();
                let texts = values.map(|v| v.map(|v| BASE64.encode(v)));
                Texts::Quoted(texts.collect())
            }
            List(_) => {
                let lists = values.as_list::<i32>();
                let items = self.texts(lists.values())?;
                Texts::List(lists.clone(), Box::new(items))
            }
            Struct(_) => {
                let values = values.as_struct();
                let fields = values.columns().iter().map(|c| self.texts(c));
                Texts::Struct(values.clone(), fields.collect::<Result<_>>()?)
            }
            Map(..) => {
                let maps = values.as_map();
                let items = self.texts(maps.values())?;
                Texts::Map(maps.clone(), self.keys(maps.keys())?, Box::new(items))
            }
            _ => Texts::Quoted(self.cast(values)?),
        })
    }

    /// The keys of maps, which are the texts of the values that Spark has for them inside.
    fn keys(&self, keys: &ArrayRef) -> Result<StringArray> {
        use DataType::*;
        let number = match keys.data_type() {
            Interval(IntervalUnit::YearMonth) => {
                let months = keys.as_primitive::<IntervalYearMonthType>().iter();
                return Ok(months.map(|m| m.map(|m| m.to_string())).collect());
            }
            Date32 => Int32,
            Timestamp(..) | Duration(_) => Int64,
            _ => return self.cast(keys),
        };
        self.cast(&arrow_cast(keys, &number)?)
    }

    /// Writes a value, which is inside of `depth` objects.
    fn write(&self, values: &Texts, row: usize, depth: usize, out: &mut String) {
        if values.is_null(row) {
            out.push_str("null");
            return;
        }
        match values {
            Texts::Plain(texts) => out.push_str(texts.value(row)),
            Texts::Float(texts) => {
                let text = texts.value(row);
                // `NaN` and the infinities.
                if text.ends_with(|c: char| c.is_ascii_digit()) {
                    out.push_str(text);
                } else {
                    self.write_text(text, out);
                }
            }
            Texts::Quoted(texts) => self.write_text(texts.value(row), out),
            Texts::List(lists, items) => {
                let space = if self.settings.pretty { " " } else { "" };
                out.push('[');
                let offsets = lists.value_offsets();
                for (i, item) in (offsets[row]..offsets[row + 1]).enumerate() {
                    if i > 0 {
                        out.push(',');
                    }
                    out.push_str(space);
                    self.write(items, item as usize, depth, out);
                }
                out.push_str(space);
                out.push(']');
            }
            Texts::Struct(structs, fields) => {
                let names = structs.fields().iter().map(|f| f.name().as_str());
                let fields = names.zip(fields);
                let fields = fields
                    .filter(|(_, f)| !(self.settings.ignore_null_fields && f.is_null(row)))
                    .map(|(name, f)| (name, f, row));
                self.write_object(fields, depth, out);
            }
            Texts::Map(maps, keys, items) => {
                let offsets = maps.value_offsets();
                let entries = offsets[row] as usize..offsets[row + 1] as usize;
                let entries = entries.map(|i| (keys.value(i), items.as_ref(), i));
                self.write_object(entries, depth, out);
            }
            Texts::Null => out.push_str("null"),
        }
    }

    fn write_object<'t>(
        &self,
        fields: impl Iterator<Item = (&'t str, &'t Texts, usize)>,
        depth: usize,
        out: &mut String,
    ) {
        let pretty = self.settings.pretty;
        let new_line = |depth: usize, out: &mut String| {
            if pretty {
                out.push('\n');
                out.extend(std::iter::repeat_n("  ", depth));
            }
        };
        out.push('{');
        let mut is_empty = true;
        for (name, values, row) in fields {
            if !is_empty {
                out.push(',');
            }
            is_empty = false;
            new_line(depth + 1, out);
            self.write_text(name, out);
            out.push_str(if pretty { " : " } else { ":" });
            self.write(values, row, depth + 1, out);
        }
        if !is_empty {
            new_line(depth, out);
        } else if pretty {
            out.push(' ');
        }
        out.push('}');
    }

    fn write_text(&self, text: &str, out: &mut String) {
        out.push('"');
        for c in text.chars() {
            if self.settings.only_ascii && !c.is_ascii() {
                jackson::write_escapes(c, out);
            } else {
                jackson::write_char(c, out);
            }
        }
        out.push('"');
    }
}

/// The type of the rows of a `json_tuple` with `width` names: an array of one struct.
fn tuple_type(width: usize) -> DataType {
    let fields = (0..width).map(|i| Field::new(format!("c{i}"), DataType::Utf8, true));
    DataType::new_list(DataType::Struct(fields.collect()), true)
}

/// The array that a call of `json_tuple` generates rows from. `array` makes one of its arguments.
pub fn tuple_rows(
    args: Vec<Expr>,
    schema: &DFSchema,
    array: impl Fn(Vec<Expr>) -> Result<Expr>,
) -> Result<Expr> {
    let width = args.len().saturating_sub(1);
    if width == 0 {
        return plan_err!(
            "[WRONG_NUM_ARGS.WITHOUT_SUGGESTION] The `json_tuple` requires > 1 parameters but the \
             actual number is {}. SQLSTATE: 42605",
            args.len()
        );
    }
    for arg in &args {
        let given = arg.get_type(schema)?;
        if !given.is_string() {
            return plan_err!(
                "[DATATYPE_MISMATCH.NON_STRING_TYPE] Cannot resolve `json_tuple` due to data type \
                 mismatch: all arguments of the function must be strings, not {}. SQLSTATE: 42K09",
                catalog_string(&given)
            );
        }
    }
    let mut args = args.into_iter();
    let text = args.next().expect("there are two arguments");
    let text = text.cast_to(&DataType::Utf8, schema)?;
    let names = args.map(|name| name.cast_to(&DataType::Utf8, schema));
    let names = array(names.collect::<Result<_>>()?)?;
    let to = lit(ScalarValue::try_from(&tuple_type(width))?);
    Ok(json_tuple().call(vec![text, names, to]))
}

/// `json_tuple(text, names)`.
fn tuples(call: &Call) -> Result<ArrayRef> {
    let DataType::List(item) = call.return_type else {
        return internal_err!("json_tuple returns a list");
    };
    let DataType::Struct(fields) = item.data_type() else {
        return internal_err!("json_tuple returns structs");
    };
    let (texts, names) = (
        call.args[0].as_string::<i32>(),
        call.args[1].as_list::<i32>(),
    );
    let mut rows = Vec::with_capacity(call.rows);
    for row in 0..call.rows {
        let names = names.value(row);
        let names: Vec<Option<&str>> = names.as_string::<i32>().iter().collect();
        let mut values = vec![Value::Null; fields.len()];
        if texts.is_valid(row) && read_tuple(texts.value(row), &names, &mut values).is_err() {
            values.fill(Value::Null);
        }
        rows.push(Value::Struct(values));
    }
    let structs = build(rows, item.data_type())?;
    let offsets = OffsetBuffer::from_repeated_length(1, call.rows);
    let lists = ListArray::try_new(Arc::clone(item), offsets, structs, None)?;
    Ok(Arc::new(lists))
}

fn read_tuple(
    text: &str,
    names: &[Option<&str>],
    values: &mut [Value],
) -> std::result::Result<(), Malformed> {
    let mut parser = Parser::new(text);
    if parser.next()? != Token::StartObject {
        return Err(Malformed);
    }
    while let Token::Field(name) = parser.next()? {
        let token = parser.next()?;
        if !names.iter().flatten().any(|n| name.is(n)) {
            parser.skip_children()?;
            continue;
        }
        let value = match token {
            Token::Null => Value::Null,
            Token::String(text) => Value::Text(text.decode().into_owned()),
            _ => {
                let mut text = String::new();
                jackson::copy(&mut parser, &mut text)?;
                Value::Text(text)
            }
        };
        for (n, v) in names.iter().zip(values.iter_mut()) {
            if n.is_some_and(|n| name.is(n)) {
                *v = value.clone();
            }
        }
    }
    Ok(())
}

/// `json_object_keys(text)`.
fn keys(call: &Call) -> Result<ArrayRef> {
    let names = |text: &str| {
        let mut parser = Parser::new(text);
        if parser.next()? != Token::StartObject {
            return Err(Malformed);
        }
        let mut names = vec![];
        while let Token::Field(name) = parser.next()? {
            names.push(name.decode().into_owned());
            parser.next()?;
            parser.skip_children()?;
        }
        Ok(names)
    };
    let mut out = ListBuilder::new(StringBuilder::new());
    for text in call.args[0].as_string::<i32>() {
        let names = text.and_then(|text| names(text).ok());
        out.append_option(names.map(|names| names.into_iter().map(Some)));
    }
    Ok(Arc::new(out.finish()))
}

/// `json_array_length(text)`.
fn lengths(call: &Call) -> Result<ArrayRef> {
    let length = |text: &str| {
        let mut parser = Parser::new(text);
        if parser.next()? != Token::StartArray {
            return Err(Malformed);
        }
        let mut length = 0;
        while parser.next()? != Token::EndArray {
            parser.skip_children()?;
            length += 1;
        }
        Ok(length)
    };
    let texts = call.args[0].as_string::<i32>().iter();
    let lengths = texts.map(|text| text.and_then(|text| length(text).ok()));
    Ok(Arc::new(lengths.collect::<Int32Array>()))
}

/// The type that `schema_of_json` finds for a value.
#[derive(Debug, Clone, PartialEq)]
enum Inferred {
    Null,
    Boolean,
    Long,
    Decimal(i64, i64),
    Double,
    String,
    Timestamp,
    Array(Box<Inferred>),
    /// The fields in the order of their names.
    Struct(Vec<(String, Inferred)>),
}

/// The most digits that a decimal can have.
const MAX_PRECISION: i64 = 38;

struct InferenceSettings {
    features: Features,
    formats: TimeFormats,
    primitives_as_string: bool,
    prefers_decimal: bool,
    infer_timestamp: bool,
    drop_null_fields: bool,
}

fn infer_schema(text: &str, options: &Options, zone: Option<&str>) -> Result<String> {
    options.check_locale()?;
    let settings = InferenceSettings {
        features: features(options)?,
        formats: TimeFormats::new(options)?,
        primitives_as_string: options.flag("primitivesAsString", false)?,
        prefers_decimal: options.flag("prefersDecimal", false)?,
        infer_timestamp: options.flag("inferTimestamp", false)?,
        drop_null_fields: options.flag("dropFieldIfAllNull", false)?,
    };
    let mut parser = Parser::with_features(text, settings.features);
    if parser.at_end() {
        return Ok("STRING".into());
    }
    let mut times = TimeReader::try_new(&settings.formats, zone)?;
    let inferred = parser.next().map_err(Stop::from);
    let inferred = inferred.and_then(|_| infer(&mut parser, &settings, &mut times));
    let inferred = match inferred {
        Ok(inferred) => inferred,
        Err(Stop::Error(e)) => return Err(e),
        Err(Stop::Malformed) => {
            return exec_err!("schema_of_json cannot parse the JSON string: {text}")
        }
    };
    let drop = settings.drop_null_fields;
    let inferred = match inferred {
        Inferred::Struct(_) => inferred.canonical(drop).unwrap_or(Inferred::Struct(vec![])),
        Inferred::Array(item) if matches!(*item, Inferred::Struct(_)) => {
            let item = item.canonical(drop).unwrap_or(Inferred::Struct(vec![]));
            Inferred::Array(Box::new(item))
        }
        inferred => inferred.canonical(drop).unwrap_or(Inferred::String),
    };
    inferred.sql()
}

/// The type of the value that starts at the current token. Moves to the end of it.
fn infer(
    parser: &mut Parser,
    settings: &InferenceSettings,
    times: &mut TimeReader,
) -> std::result::Result<Inferred, Stop> {
    Ok(match parser.token().ok_or(Malformed)? {
        Token::Null => Inferred::Null,
        Token::String(text) => {
            let text = text.decode();
            let timestamp = DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()));
            let decimal = match settings.prefers_decimal {
                true => decimal_type(&text.replace(',', "")),
                false => None,
            };
            if text.is_empty() {
                Inferred::Null
            } else if let Some(decimal) = decimal {
                decimal
            } else if settings.infer_timestamp && times.read(&text, &timestamp)?.is_some() {
                Inferred::Timestamp
            } else {
                Inferred::String
            }
        }
        Token::StartObject => {
            let mut fields = vec![];
            while let Token::Field(name) = parser.next()? {
                parser.next()?;
                let name = name.decode().into_owned();
                fields.push((name, infer(parser, settings, times)?));
            }
            fields.sort_by(|(a, _), (b, _)| compare_names(a, b));
            Inferred::Struct(fields)
        }
        Token::StartArray => {
            let mut item = Inferred::Null;
            while parser.next()? != Token::EndArray {
                item = item.merge(infer(parser, settings, times)?);
            }
            Inferred::Array(Box::new(item))
        }
        _ if settings.primitives_as_string => Inferred::String,
        Token::True | Token::False => Inferred::Boolean,
        Token::Integer(text) if text.parse::<i64>().is_ok() => Inferred::Long,
        Token::Integer(text) => decimal_type(text).unwrap_or(Inferred::Double),
        Token::Float(text) if settings.prefers_decimal => {
            decimal_type(text).unwrap_or(Inferred::Double)
        }
        // Which Spark fails to make a decimal of.
        Token::NonNumeric(_) if settings.prefers_decimal => return Err(Stop::Malformed),
        Token::Float(_) | Token::NonNumeric(_) => Inferred::Double,
        Token::Field(_) | Token::EndObject | Token::EndArray => return Err(Stop::Malformed),
    })
}

/// As Java compares strings.
fn compare_names(a: &str, b: &str) -> Ordering {
    a.encode_utf16().cmp(b.encode_utf16())
}

/// The decimal that Java's `BigDecimal` makes of `text`, unless it is too long.
fn decimal_type(text: &str) -> Option<Inferred> {
    let (number, exponent) = match text.split_once(['e', 'E']) {
        Some((number, exponent)) => (number, exponent.parse::<i64>().ok()?),
        None => (text, 0),
    };
    let number = number.strip_prefix(['-', '+']).unwrap_or(number);
    let (integral, fraction) = number.split_once('.').unwrap_or((number, ""));
    let digits = || integral.bytes().chain(fraction.bytes());
    if digits().next().is_none() || !digits().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let precision = digits().skip_while(|b| *b == b'0').count().max(1) as i64;
    let scale = fraction.len() as i64 - exponent;
    let precision = precision.max(scale);
    (precision <= MAX_PRECISION).then_some(Inferred::Decimal(precision, scale))
}

impl Inferred {
    /// The type that has the values of both.
    fn merge(self, other: Self) -> Self {
        use Inferred::*;
        match (self, other) {
            (Null, t) | (t, Null) => t,
            (a, b) if a == b => a,
            (Long | Double | Decimal(..), Double) | (Double, Long | Decimal(..)) => Double,
            (Long, Decimal(p, s)) | (Decimal(p, s), Long) => {
                // The decimal that has every `BIGINT`.
                Decimal(20, 0).merge_decimals((p, s))
            }
            (a @ Decimal(..), Decimal(p, s)) => a.merge_decimals((p, s)),
            (Array(a), Array(b)) => Array(Box::new(a.merge(*b))),
            (Struct(a), Struct(b)) => Struct(merge_fields(a, b)),
            _ => String,
        }
    }

    fn merge_decimals(self, (p, s): (i64, i64)) -> Self {
        let Inferred::Decimal(precision, scale) = self else {
            return self;
        };
        let range = (precision - scale).max(p - s);
        let scale = scale.max(s);
        match range + scale <= MAX_PRECISION {
            true => Inferred::Decimal(range + scale, scale),
            false => Inferred::Double,
        }
    }

    /// The type without fields that have no name or no type of their own. `None` if nothing is left.
    fn canonical(self, drop_null_fields: bool) -> Option<Self> {
        match self {
            Inferred::Null if drop_null_fields => None,
            Inferred::Null => Some(Inferred::String),
            Inferred::Array(item) => {
                let item = item.canonical(drop_null_fields)?;
                Some(Inferred::Array(Box::new(item)))
            }
            Inferred::Struct(fields) => {
                let fields = fields.into_iter().filter(|(name, _)| !name.is_empty());
                let fields = fields.filter_map(|(n, t)| Some((n, t.canonical(drop_null_fields)?)));
                let fields: Vec<_> = fields.collect();
                (!fields.is_empty()).then_some(Inferred::Struct(fields))
            }
            other => Some(other),
        }
    }

    /// The type in DDL.
    fn sql(&self) -> Result<String> {
        Ok(match self {
            Inferred::Null | Inferred::String => "STRING".into(),
            Inferred::Boolean => "BOOLEAN".into(),
            Inferred::Long => "BIGINT".into(),
            Inferred::Double => "DOUBLE".into(),
            Inferred::Timestamp => "TIMESTAMP".into(),
            Inferred::Decimal(_, scale) if *scale < 0 => {
                return exec_err!(
                    "[NEGATIVE_SCALE_DISALLOWED] Negative scale is not allowed: '{scale}'. \
                     SQLSTATE: 0A000"
                )
            }
            Inferred::Decimal(precision, scale) => format!("DECIMAL({precision},{scale})"),
            Inferred::Array(item) => format!("ARRAY<{}>", item.sql()?),
            Inferred::Struct(fields) => {
                let field = |(name, t): &(String, Inferred)| {
                    let plain = |c: char| c.is_ascii_alphanumeric() || c == '_';
                    let quoted =
                        name.starts_with(|c: char| c.is_ascii_digit()) || !name.chars().all(plain);
                    let name = match quoted {
                        true => format!("`{}`", name.replace('`', "``")),
                        false => name.clone(),
                    };
                    Ok(format!("{name}: {}", t.sql()?))
                };
                let fields = fields.iter().map(field).collect::<Result<Vec<_>>>()?;
                format!("STRUCT<{}>", fields.join(", "))
            }
        })
    }
}

/// The fields of both, which are in the order of their names.
fn merge_fields(a: Vec<(String, Inferred)>, b: Vec<(String, Inferred)>) -> Vec<(String, Inferred)> {
    let mut merged = vec![];
    let (mut a, mut b) = (a.into_iter().peekable(), b.into_iter().peekable());
    loop {
        let order = match (a.peek(), b.peek()) {
            (Some((x, _)), Some((y, _))) => compare_names(x, y),
            (Some(_), None) => Ordering::Less,
            (None, Some(_)) => Ordering::Greater,
            (None, None) => return merged,
        };
        match order {
            Ordering::Less => merged.extend(a.next()),
            Ordering::Greater => merged.extend(b.next()),
            Ordering::Equal => {
                let pair = a.next().zip(b.next());
                merged.extend(pair.map(|((name, x), (_, y))| (name, x.merge(y))));
            }
        }
    }
}
