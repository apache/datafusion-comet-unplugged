// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Spark's `CAST` and `TRY_CAST`, where DataFusion's differ.
//!
//! [`SparkCasts`] is the last analyzer rule, so that it also replaces the casts that coerce
//! arguments. It leaves the casts that are the same, which DataFusion's optimizer understands.

use std::fmt::Write;
use std::sync::Arc;

use chrono::NaiveDate;
use datafusion::arrow::array::{
    new_null_array, Array, ArrayRef, AsArray, BinaryArray, BooleanArray, Date32Array,
    Decimal128Array, ListArray, MapArray, PrimitiveArray, StringArray, StringBuilder, StructArray,
    TimestampMicrosecondArray,
};
use datafusion::arrow::compute::{cast as arrow_cast, cast_with_options, CastOptions};
use datafusion::arrow::datatypes::{
    ArrowPrimitiveType, DataType, Date32Type, Decimal128Type, DurationMicrosecondType, Field,
    FieldRef, Float32Type, Float64Type, Int16Type, Int32Type, Int64Type, Int8Type,
    IntervalMonthDayNano, IntervalMonthDayNanoType, IntervalUnit, IntervalYearMonthType, TimeUnit,
    TimestampMicrosecondType,
};
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::common::{exec_err, internal_err, plan_err, DFSchema, Result, ScalarValue};
use datafusion::logical_expr::expr::{Cast, ScalarFunction, TryCast};
use datafusion::logical_expr::expr_rewriter::NamePreserver;
use datafusion::logical_expr::simplify::SimplifyContext;
use datafusion::logical_expr::utils::merge_schema;
use datafusion::logical_expr::{
    ColumnarValue, Expr, ExprSchemable, LogicalPlan, ReturnFieldArgs, ScalarFunctionArgs,
    ScalarUDF, ScalarUDFImpl, Signature, Volatility,
};
use datafusion::optimizer::simplify_expressions::ExprSimplifier;
use datafusion::optimizer::AnalyzerRule;

use crate::connect::catalog_string;
use crate::datetime::{utc, Zone};

pub fn cast_functions() -> Vec<Arc<ScalarUDF>> {
    vec![spark_cast("spark_cast"), spark_cast("spark_try_cast")]
}

fn spark_cast(name: &'static str) -> Arc<ScalarUDF> {
    Arc::new(ScalarUDF::new_from_impl(SparkCast {
        name,
        tolerant: name == "spark_try_cast",
        signature: Signature::any(2, Volatility::Immutable),
    }))
}

/// The value of an expression that has no columns.
pub fn constant(e: Expr, options: &ConfigOptions) -> Result<ScalarValue> {
    let context = SimplifyContext::builder()
        .with_config_options(Arc::new(options.clone()))
        .build();
    match ExprSimplifier::new(context).simplify(e.clone())? {
        Expr::Literal(value, _) => Ok(value),
        _ => plan_err!("{e} is not a constant"),
    }
}

/// A constant as the string that Spark makes of it. `None` if it is NULL.
pub fn text_of(e: Expr, options: &ConfigOptions) -> Result<Option<String>> {
    let value = constant(e, options)?;
    let zone = options.execution.time_zone.as_ref().map(|z| z.as_str());
    let caster = Caster {
        ansi: options.execution.enable_ansi_mode,
        tolerant: false,
        zone: &Zone::parse(zone)?,
    };
    let text = caster.cast(&value.to_array()?, &DataType::Utf8)?;
    Ok(match ScalarValue::try_from_array(&text, 0)? {
        ScalarValue::Utf8(text) => text,
        _ => None,
    })
}

/// Replaces the casts that are not Spark's.
#[derive(Debug, Default)]
pub struct SparkCasts;

impl AnalyzerRule for SparkCasts {
    fn name(&self) -> &str {
        "spark_casts"
    }

    fn analyze(&self, plan: LogicalPlan, _: &ConfigOptions) -> Result<LogicalPlan> {
        let (cast, try_cast) = (spark_cast("spark_cast"), spark_cast("spark_try_cast"));
        let plan = plan.transform_up_with_subqueries(|plan| {
            let mut schema = merge_schema(&plan.inputs());
            // A plan that was optimized before has filters in its scans.
            if let LogicalPlan::TableScan(scan) = &plan {
                let columns = scan.source.schema();
                let name = scan.table_name.clone();
                schema.merge(&DFSchema::try_from_qualified_schema(name, &columns)?);
            }
            let names = NamePreserver::new(&plan);
            let replace = |e: Expr| {
                let (value, to, function) = match &e {
                    Expr::Cast(Cast { expr, field }) => (expr, field, &cast),
                    Expr::TryCast(TryCast { expr, field }) => (expr, field, &try_cast),
                    _ => return Ok(Transformed::no(e)),
                };
                if !is_ours(&value.get_type(&schema)?, to.data_type()) {
                    return Ok(Transformed::no(e));
                }
                // Of an array, since a NULL `timestamp` equals a NULL `timestamp_ntz`, and the
                // optimizer would compute only one of the casts to them.
                let item = Field::new_list_field(to.data_type().clone(), true);
                let to = ScalarValue::try_from(&DataType::List(Arc::new(item)))?;
                let to = Expr::Literal(to, None);
                let args = vec![value.as_ref().clone(), to];
                let call = ScalarFunction::new_udf(Arc::clone(function), args);
                Ok(Transformed::yes(Expr::ScalarFunction(call)))
            };
            let plan = plan.map_expressions(|expr| {
                let name = names.save(&expr);
                Ok(expr.transform_up(replace)?.update_data(|e| name.restore(e)))
            })?;
            if plan.transformed {
                plan.map_data(LogicalPlan::recompute_schema)
            } else {
                Ok(plan)
            }
        })?;
        Ok(plan.data)
    }
}

fn is_integer(t: &DataType) -> bool {
    use DataType::*;
    matches!(t, Int8 | Int16 | Int32 | Int64)
}

fn is_float(t: &DataType) -> bool {
    matches!(t, DataType::Float32 | DataType::Float64)
}

fn is_number(t: &DataType) -> bool {
    is_integer(t) || is_float(t) || matches!(t, DataType::Decimal128(..))
}

fn is_micros(t: &DataType) -> bool {
    matches!(t, DataType::Timestamp(TimeUnit::Microsecond, _))
}

/// Whether [`Caster`] does the cast, and not arrow.
fn is_ours(from: &DataType, to: &DataType) -> bool {
    use DataType::*;
    if from == to || from.is_null() {
        return false;
    }
    match (from, to) {
        (List(_) | Struct(_) | Map(..), t) if t.is_string() => true,
        (List(_), List(_)) | (Struct(_), Struct(_)) | (Map(..), Map(..)) => true,
        (f, t) if f.is_string() => is_number(t) || matches!(t, Boolean | Date32) || is_micros(t),
        (Binary | LargeBinary | BinaryView, t) => t.is_string(),
        (f, t) if is_integer(f) && is_integer(t) => f.primitive_width() > t.primitive_width(),
        (f, t) if is_integer(f) => matches!(t, Decimal128(..) | Date32 | Binary) || is_micros(t),
        (f, t) if is_float(f) => {
            is_integer(t)
                || matches!(t, Decimal128(..) | Date32 | Binary)
                || is_micros(t)
                || t.is_string()
        }
        (Decimal128(p, s), Decimal128(to_p, to_s)) => {
            let integral = |p: &u8, s: &i8| i16::from(*p) - i16::from(*s);
            to_s < s || integral(to_p, to_s) < integral(p, s)
        }
        (Decimal128(..), t) => {
            is_integer(t) || matches!(t, Boolean | Date32 | Binary) || is_micros(t) || t.is_string()
        }
        (Duration(TimeUnit::Microsecond), t) => t.is_string(),
        (Interval(IntervalUnit::YearMonth | IntervalUnit::MonthDayNano), t) => t.is_string(),
        (Boolean, t) => matches!(t, Decimal128(..) | Date32 | Binary) || is_micros(t),
        (Date32, t) => is_number(t) || matches!(t, Boolean | Binary) || t.is_string(),
        (Timestamp(TimeUnit::Microsecond, Some(_)), Timestamp(TimeUnit::Microsecond, None)) => true,
        (f, t) if is_micros(f) => is_number(t) || matches!(t, Boolean | Binary) || t.is_string(),
        _ => false,
    }
}

/// `spark_cast(value, type)`, where the type is that of the items of an array.
#[derive(Debug, PartialEq, Eq, Hash)]
struct SparkCast {
    name: &'static str,
    /// Whether an error gives NULL, as with `TRY_CAST`.
    tolerant: bool,
    signature: Signature,
}

impl ScalarUDFImpl for SparkCast {
    fn name(&self) -> &str {
        self.name
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _: &[DataType]) -> Result<DataType> {
        internal_err!("return_field_from_args has the type")
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        let DataType::List(to) = args.arg_fields[1].data_type() else {
            return plan_err!("The second argument of {} is an array", self.name);
        };
        Ok(Arc::new(Field::new(
            self.name,
            to.data_type().clone(),
            true,
        )))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let execution = &args.config_options.execution;
        let zone = Zone::parse(execution.time_zone.as_ref().map(|z| z.as_str()))?;
        let caster = Caster {
            ansi: self.tolerant || execution.enable_ansi_mode,
            tolerant: self.tolerant,
            zone: &zone,
        };
        let to = args.return_field.data_type();
        Ok(match &args.args[0] {
            ColumnarValue::Scalar(value) => {
                let value = caster.cast(&value.to_array()?, to)?;
                ColumnarValue::Scalar(ScalarValue::try_from_array(&value, 0)?)
            }
            ColumnarValue::Array(values) => ColumnarValue::Array(caster.cast(values, to)?),
        })
    }
}

/// Why a value cannot be cast.
pub(crate) enum Invalid {
    Malformed,
    Overflow,
}

pub(crate) type Converted<T> = std::result::Result<T, Invalid>;

/// Writes the value of a row, which is not NULL.
type Writer<'a> = Box<dyn Fn(usize, &mut String) -> Result<()> + 'a>;

pub(crate) struct Caster<'a> {
    /// Whether the rules are those of ANSI mode, which `TRY_CAST` always has.
    pub ansi: bool,
    /// Whether an error gives NULL in spite of those rules.
    pub tolerant: bool,
    pub zone: &'a Zone<'a>,
}

impl Caster<'_> {
    pub fn cast(&self, from: &ArrayRef, to: &DataType) -> Result<ArrayRef> {
        use DataType::*;
        if from.data_type() == to {
            return Ok(Arc::clone(from));
        }
        if from.data_type().is_null() {
            return Ok(new_null_array(to, from.len()));
        }
        if !is_ours(from.data_type(), to) {
            let options = CastOptions {
                safe: self.tolerant || !self.ansi,
                ..Default::default()
            };
            return Ok(cast_with_options(from, to, &options)?);
        }
        if self.is_mismatch(from.data_type(), to) {
            return plan_err!(
                "[DATATYPE_MISMATCH.CAST_WITHOUT_SUGGESTION] Cannot cast \"{}\" to \"{}\". \
                 SQLSTATE: 42K09",
                sql_type(from.data_type()),
                sql_type(to)
            );
        }
        match to {
            Utf8 => return Ok(Arc::new(self.texts(from)?)),
            LargeUtf8 | Utf8View => return Ok(arrow_cast(&self.texts(from)?, to)?),
            List(_) | Struct(_) | Map(..) => return self.nested(from, to),
            _ => {}
        }
        match from.data_type() {
            Utf8 => self.strings(from.as_string(), to),
            LargeUtf8 | Utf8View => self.strings(arrow_cast(from, &Utf8)?.as_string(), to),
            Int8 | Int16 | Int32 | Int64 if to == &Binary => {
                let width = from.data_type().primitive_width().unwrap_or(8);
                let values = arrow_cast(from, &Int64)?;
                let values = values.as_primitive::<Int64Type>().iter();
                let bytes = values.map(|v| v.map(|v| v.to_be_bytes()[8 - width..].to_vec()));
                Ok(Arc::new(bytes.collect::<BinaryArray>()))
            }
            Int8 | Int16 | Int32 | Int64 => {
                let values = arrow_cast(from, &Int64)?;
                let values = values.as_primitive::<Int64Type>();
                self.numbers(from, values, to, Number::Integer)
            }
            Float32 | Float64 => {
                let values = arrow_cast(from, &Float64)?;
                let values = values.as_primitive::<Float64Type>();
                self.numbers(from, values, to, Number::Float)
            }
            // Spark goes through a double, which can round up.
            Decimal128(p, scale) if self.ansi && *p > 18 && matches!(to, Int8 | Int16 | Int32) => {
                let number = |v| {
                    let double = format!("{v}e-{scale}").parse();
                    Number::Float(double.expect("it is a number"))
                };
                self.numbers(from, from.as_primitive::<Decimal128Type>(), to, number)
            }
            Decimal128(_, scale) => {
                let number = |v| Number::Decimal(v, *scale);
                self.numbers(from, from.as_primitive::<Decimal128Type>(), to, number)
            }
            Timestamp(..) if matches!(to, Timestamp(_, None)) => {
                let values = from.as_primitive::<TimestampMicrosecondType>();
                let local = |v| -> Result<i64> {
                    Ok(self.zone.at(utc(v)?).local.and_utc().timestamp_micros())
                };
                let values: TimestampMicrosecondArray = values.try_unary(local)?;
                Ok(Arc::new(values))
            }
            Timestamp(..) => {
                let values = from.as_primitive::<TimestampMicrosecondType>();
                self.numbers(from, values, to, Number::Micros)
            }
            Boolean => {
                let values = from.as_boolean().iter();
                let values: PrimitiveArray<Int64Type> = values.map(|v| v.map(i64::from)).collect();
                if is_micros(to) {
                    return Ok(arrow_cast(&values, to)?);
                }
                self.numbers(from, &values, to, Number::Integer)
            }
            // NULL for every date, without ANSI mode.
            Date32 => Ok(new_null_array(to, from.len())),
            other => internal_err!("There is no cast of {other} to {to}"),
        }
    }

    /// Whether Spark's analyzer rejects the cast.
    fn is_mismatch(&self, from: &DataType, to: &DataType) -> bool {
        use DataType::*;
        match (from, to) {
            (f, t) if f.is_string() || t.is_string() => false,
            (Timestamp(_, Some(_)), Timestamp(..)) => false,
            (Timestamp(_, None), _) | (_, Timestamp(_, None) | Date32) => true,
            (f, Binary) => self.ansi || !is_integer(f),
            (Boolean, Timestamp(..)) | (Timestamp(..), Boolean) | (Date32, _) => self.ansi,
            _ => false,
        }
    }

    /// The value, or what the mode says of one that is not valid.
    fn check<T>(
        &self,
        value: Converted<T>,
        text: impl FnOnce() -> Result<String>,
        from: &DataType,
        to: &DataType,
    ) -> Result<Option<T>> {
        let invalid = match value {
            Ok(value) => return Ok(Some(value)),
            Err(_) if self.tolerant || !self.ansi => return Ok(None),
            Err(invalid) => invalid,
        };
        let (text, from, to_type) = (text()?, sql_type(from), sql_type(to));
        match (invalid, to) {
            (Invalid::Overflow, DataType::Decimal128(p, s)) => exec_err!(
                "[NUMERIC_VALUE_OUT_OF_RANGE.WITH_SUGGESTION] {text} cannot be represented as \
                 Decimal({p}, {s}). If necessary set \"spark.sql.ansi.enabled\" to \"false\" to \
                 bypass this error, and return NULL instead. SQLSTATE: 22003"
            ),
            (Invalid::Overflow, _) => exec_err!(
                "[CAST_OVERFLOW] The value {text} of the type \"{from}\" cannot be cast to \
                 \"{to_type}\" due to an overflow. Use `try_cast` to tolerate overflow and return \
                 NULL instead. SQLSTATE: 22003"
            ),
            (Invalid::Malformed, _) => exec_err!(
                "[CAST_INVALID_INPUT] The value '{text}' of the type \"{from}\" cannot be cast to \
                 \"{to_type}\" because it is malformed. Correct the value as per the syntax, or \
                 change its target type. Use `try_cast` to tolerate malformed input and return \
                 NULL instead. SQLSTATE: 22018"
            ),
        }
    }

    fn strings(&self, from: &StringArray, to: &DataType) -> Result<ArrayRef> {
        use DataType::*;
        macro_rules! values {
            ($array:ty, $parse:expr) => {{
                let parse = $parse;
                let parsed = from.iter().map(|text| match text {
                    Some(t) => self.check(parse(t), || Ok(t.to_string()), from.data_type(), to),
                    None => Ok(None),
                });
                parsed.collect::<Result<$array>>()?
            }};
        }
        // ANSI mode does not take the fraction of `1.5`.
        let fraction = !self.ansi;
        macro_rules! integers {
            ($type:ty) => {{
                let parse = |text: &str| {
                    let value = parse_integer(text, fraction).ok_or(Invalid::Malformed)?;
                    value.try_into().map_err(|_| Invalid::Malformed)
                };
                Arc::new(values!(PrimitiveArray<$type>, parse))
            }};
        }
        Ok(match to {
            Int8 => integers!(Int8Type),
            Int16 => integers!(Int16Type),
            Int32 => integers!(Int32Type),
            Int64 => integers!(Int64Type),
            Float32 => Arc::new(values!(PrimitiveArray<Float32Type>, parse_float::<f32>)),
            Float64 => Arc::new(values!(PrimitiveArray<Float64Type>, parse_float::<f64>)),
            Decimal128(p, s) => {
                let values = values!(Decimal128Array, |text: &str| parse_decimal(text, *p, *s));
                Arc::new(values.with_precision_and_scale(*p, *s)?)
            }
            Boolean => Arc::new(values!(BooleanArray, parse_boolean)),
            Date32 => {
                let parse = |text: &str| {
                    let date = parse_date(text).ok_or(Invalid::Malformed)?;
                    Ok(Date32Type::from_naive_date(date))
                };
                Arc::new(values!(Date32Array, parse))
            }
            Timestamp(_, tz) => {
                let zone = tz.as_ref().map(|_| self.zone);
                let parse = |text: &str| parse_timestamp(text, zone).ok_or(Invalid::Malformed);
                let values = values!(TimestampMicrosecondArray, parse);
                Arc::new(values.with_timezone_opt(tz.clone()))
            }
            other => return internal_err!("There is no cast of a string to {other}"),
        })
    }

    /// Casts `values`, which are those of `from` as numbers.
    fn numbers<T: ArrowPrimitiveType>(
        &self,
        from: &ArrayRef,
        values: &PrimitiveArray<T>,
        to: &DataType,
        number: impl Fn(T::Native) -> Number,
    ) -> Result<ArrayRef> {
        use DataType::*;
        macro_rules! values {
            ($array:ty, $convert:expr) => {{
                let convert = $convert;
                let converted = values.iter().enumerate().map(|(row, value)| {
                    let Some(number) = value.map(&number) else {
                        return Ok(None);
                    };
                    // Which has no digits for Spark to parse.
                    if matches!(to, Decimal128(..)) && !number.to_double().is_finite() {
                        return Ok(None);
                    }
                    let text = || Ok(self.texts(&from.slice(row, 1))?.value(0).to_string());
                    self.check(convert(number), text, from.data_type(), to)
                });
                converted.collect::<Result<$array>>()?
            }};
        }
        macro_rules! integers {
            ($native:ty, $type:ty) => {{
                let convert = |n: Number| {
                    let value = n.to_integer(self.ansi)?;
                    match <$native>::try_from(value) {
                        Ok(value) => Ok(value),
                        // Without ANSI mode it wraps, except for times.
                        Err(_) if self.ansi || matches!(n, Number::Micros(_)) => {
                            Err(Invalid::Overflow)
                        }
                        // A double first becomes an `int`, even for the smaller types.
                        Err(_) if matches!(n, Number::Float(_)) && <$native>::BITS < 64 => {
                            Ok(value.clamp(i32::MIN.into(), i32::MAX.into()) as $native)
                        }
                        Err(_) => Ok(value as $native),
                    }
                };
                Arc::new(values!(PrimitiveArray<$type>, convert))
            }};
        }
        Ok(match to {
            Int8 => integers!(i8, Int8Type),
            Int16 => integers!(i16, Int16Type),
            Int32 => integers!(i32, Int32Type),
            Int64 => integers!(i64, Int64Type),
            Float32 => {
                let convert = |n: Number| Ok(n.to_double() as f32);
                Arc::new(values!(PrimitiveArray<Float32Type>, convert))
            }
            Float64 => {
                let convert = |n: Number| Ok(n.to_double());
                Arc::new(values!(PrimitiveArray<Float64Type>, convert))
            }
            Boolean => Arc::new(values!(BooleanArray, |n: Number| Ok(!n.is_zero()))),
            Decimal128(p, s) => {
                let convert = |n: Number| n.to_decimal(*p, *s).ok_or(Invalid::Overflow);
                let values = values!(Decimal128Array, convert);
                Arc::new(values.with_precision_and_scale(*p, *s)?)
            }
            Timestamp(_, tz) => {
                let values = values!(TimestampMicrosecondArray, |n: Number| n.to_micros());
                Arc::new(values.with_timezone_opt(tz.clone()))
            }
            other => return internal_err!("There is no cast of a number to {other}"),
        })
    }

    fn texts(&self, from: &ArrayRef) -> Result<StringArray> {
        let write = self.writer(from)?;
        let mut out = StringBuilder::with_capacity(from.len(), from.len() * 8);
        let mut text = String::new();
        for row in 0..from.len() {
            if from.is_null(row) {
                out.append_null();
            } else {
                text.clear();
                write(row, &mut text)?;
                out.append_value(&text);
            }
        }
        Ok(out.finish())
    }

    fn writer<'b>(&'b self, from: &'b ArrayRef) -> Result<Writer<'b>> {
        use DataType::*;
        Ok(match from.data_type() {
            Float32 => {
                let values = from.as_primitive::<Float32Type>();
                Box::new(move |row, out| {
                    let value = values.value(row);
                    write_double(value.into(), &format!("{value:e}"), out)
                })
            }
            Float64 => {
                let values = from.as_primitive::<Float64Type>();
                Box::new(move |row, out| {
                    let value = values.value(row);
                    write_double(value, &format!("{value:e}"), out)
                })
            }
            Decimal128(_, scale) if !self.ansi => {
                let values = from.as_primitive::<Decimal128Type>();
                Box::new(move |row, out| write_big_decimal(values.value(row), *scale, out))
            }
            Date32 => {
                let values = from.as_primitive::<Date32Type>();
                Box::new(move |row, out| write_date(values.value(row).into(), out))
            }
            Timestamp(TimeUnit::Microsecond, tz) => {
                let values = from.as_primitive::<TimestampMicrosecondType>();
                Box::new(move |row, out| {
                    let micros = values.value(row);
                    // The offsets of years that are out of chrono's range are not known.
                    let local = match utc(micros) {
                        Ok(time) if tz.is_some() => {
                            self.zone.at(time).local.and_utc().timestamp_micros()
                        }
                        _ => micros,
                    };
                    write_timestamp(local, out)
                })
            }
            Duration(TimeUnit::Microsecond) => {
                let values = from.as_primitive::<DurationMicrosecondType>();
                Box::new(move |row, out| write_day_time_interval(values.value(row), out))
            }
            Interval(IntervalUnit::MonthDayNano) => {
                let values = from.as_primitive::<IntervalMonthDayNanoType>();
                Box::new(|row, out| write_calendar_interval(values.value(row), out))
            }
            Interval(IntervalUnit::YearMonth) => {
                let values = from.as_primitive::<IntervalYearMonthType>();
                Box::new(move |row, out| {
                    let months = values.value(row);
                    let sign = if months < 0 { "-" } else { "" };
                    let months = months.unsigned_abs();
                    let (years, months) = (months / 12, months % 12);
                    write!(out, "INTERVAL '{sign}{years}-{months}' YEAR TO MONTH")?;
                    Ok(())
                })
            }
            Binary => {
                let values = from.as_binary::<i32>();
                // The client cannot read a string that is not UTF-8.
                Box::new(move |row, out| {
                    out.push_str(&String::from_utf8_lossy(values.value(row)));
                    Ok(())
                })
            }
            List(_) => {
                let list = from.as_list::<i32>();
                let item = self.nested_writer(list.values())?;
                Box::new(move |row, out| {
                    let offsets = list.value_offsets();
                    out.push('[');
                    for i in offsets[row] as usize..offsets[row + 1] as usize {
                        if i > offsets[row] as usize {
                            out.push_str(", ");
                        }
                        item(i, out)?;
                    }
                    out.push(']');
                    Ok(())
                })
            }
            Struct(_) => {
                let fields = from.as_struct().columns().iter();
                let fields = fields.map(|f| self.nested_writer(f));
                let fields = fields.collect::<Result<Vec<_>>>()?;
                Box::new(move |row, out| {
                    out.push('{');
                    for (i, field) in fields.iter().enumerate() {
                        if i > 0 {
                            out.push_str(", ");
                        }
                        field(row, out)?;
                    }
                    out.push('}');
                    Ok(())
                })
            }
            Map(..) => {
                let map = from.as_map();
                let key = self.nested_writer(map.keys())?;
                let value = self.nested_writer(map.values())?;
                Box::new(move |row, out| {
                    let offsets = map.value_offsets();
                    out.push('{');
                    for i in offsets[row] as usize..offsets[row + 1] as usize {
                        if i > offsets[row] as usize {
                            out.push_str(", ");
                        }
                        key(i, out)?;
                        out.push_str(" -> ");
                        value(i, out)?;
                    }
                    out.push('}');
                    Ok(())
                })
            }
            LargeBinary | BinaryView => {
                let texts = self.texts(&arrow_cast(from, &Binary)?)?;
                Box::new(move |row, out| {
                    out.push_str(texts.value(row));
                    Ok(())
                })
            }
            _ => {
                let texts = arrow_cast(from, &Utf8)?;
                Box::new(move |row, out| {
                    out.push_str(texts.as_string::<i32>().value(row));
                    Ok(())
                })
            }
        })
    }

    /// Writes `null` for NULL.
    fn nested_writer<'b>(&'b self, from: &'b ArrayRef) -> Result<Writer<'b>> {
        if from.data_type().is_null() {
            return Ok(Box::new(|_, out| {
                out.push_str("null");
                Ok(())
            }));
        }
        let write = self.writer(from)?;
        Ok(Box::new(move |row, out| {
            if from.is_null(row) {
                out.push_str("null");
                return Ok(());
            }
            write(row, out)
        }))
    }

    /// Casts each item, and the fields of a struct by their positions.
    fn nested(&self, from: &ArrayRef, to: &DataType) -> Result<ArrayRef> {
        use DataType::*;
        let structs = |from: &StructArray, to: &DataType| {
            let Struct(fields) = to else {
                return internal_err!("expected a struct, got {to}");
            };
            if fields.len() != from.num_columns() {
                return plan_err!(
                    "[DATATYPE_MISMATCH.CAST_WITHOUT_SUGGESTION] Cannot cast \"{}\" to \"{}\". \
                     SQLSTATE: 42K09",
                    sql_type(from.data_type()),
                    sql_type(to)
                );
            }
            if fields.is_empty() {
                return Ok(from.clone());
            }
            let columns = from.columns().iter().zip(fields);
            let columns = columns.map(|(c, f)| self.cast(c, f.data_type()));
            let nulls = from.nulls().cloned();
            Ok(StructArray::try_new(
                fields.clone(),
                columns.collect::<Result<_>>()?,
                nulls,
            )?)
        };
        Ok(match to {
            List(item) => {
                let list = from.as_list::<i32>();
                let values = self.cast(list.values(), item.data_type())?;
                let (offsets, nulls) = (list.offsets().clone(), list.nulls().cloned());
                Arc::new(ListArray::try_new(
                    Arc::clone(item),
                    offsets,
                    values,
                    nulls,
                )?)
            }
            Map(entries, sorted) => {
                let map = from.as_map();
                let values = structs(map.entries(), entries.data_type())?;
                let (offsets, nulls) = (map.offsets().clone(), map.nulls().cloned());
                let entries = Arc::clone(entries);
                Arc::new(MapArray::try_new(entries, offsets, values, nulls, *sorted)?)
            }
            to => Arc::new(structs(from.as_struct(), to)?),
        })
    }
}

fn sql_type(t: &DataType) -> String {
    catalog_string(t).to_uppercase()
}

/// A number to cast. Times are numbers of microseconds, and cast as seconds.
enum Number {
    Integer(i64),
    Float(f64),
    Decimal(i128, i8),
    Micros(i64),
}

const MICROS: i64 = 1_000_000;

impl Number {
    /// The integral part. That of a float fits in a `bigint`, except in ANSI mode.
    fn to_integer(&self, ansi: bool) -> Converted<i128> {
        Ok(match *self {
            Number::Integer(v) => v.into(),
            Number::Micros(v) => v.div_euclid(MICROS).into(),
            Number::Decimal(v, scale) => v / power_of_ten(scale.max(0) as u32),
            // 2^63 is in range for Spark too.
            Number::Float(v)
                if ansi && !(v.floor() <= i64::MAX as f64 && v.ceil() >= i64::MIN as f64) =>
            {
                return Err(Invalid::Overflow)
            }
            Number::Float(v) => (v as i64).into(),
        })
    }

    fn to_double(&self) -> f64 {
        match *self {
            Number::Integer(v) => v as f64,
            Number::Float(v) => v,
            Number::Decimal(v, scale) => v as f64 / 10f64.powi(scale.into()),
            Number::Micros(v) => v as f64 / MICROS as f64,
        }
    }

    fn is_zero(&self) -> bool {
        match *self {
            Number::Integer(v) | Number::Micros(v) => v == 0,
            Number::Float(v) => v == 0.0,
            Number::Decimal(v, _) => v == 0,
        }
    }

    fn to_decimal(&self, precision: u8, scale: i8) -> Option<i128> {
        let (value, from_scale) = match *self {
            Number::Integer(v) => (v.into(), 0),
            Number::Decimal(v, scale) => (v, scale),
            // Spark goes through the digits that it prints.
            Number::Float(_) | Number::Micros(_) => {
                let value = self.to_double();
                return match value.is_finite() {
                    true => parse_decimal(&format!("{value:e}"), precision, scale).ok(),
                    false => None,
                };
            }
        };
        let change = i32::from(scale) - i32::from(from_scale);
        let value = if change >= 0 {
            value.checked_mul(10i128.checked_pow(change.unsigned_abs())?)?
        } else {
            let divisor = power_of_ten(change.unsigned_abs());
            let (quotient, rest) = (value / divisor, value % divisor);
            let up = rest.unsigned_abs() >= divisor.unsigned_abs().div_ceil(2);
            quotient + if up { value.signum() } else { 0 }
        };
        (value.unsigned_abs() < power_of_ten(precision.into()).unsigned_abs()).then_some(value)
    }

    fn to_micros(&self) -> Converted<i64> {
        Ok(match *self {
            Number::Integer(v) => v.saturating_mul(MICROS),
            Number::Float(v) if !v.is_finite() => return Err(Invalid::Overflow),
            Number::Float(v) => (v * MICROS as f64) as i64,
            Number::Decimal(v, scale) if scale <= 6 => {
                v.wrapping_mul(power_of_ten((6 - scale) as u32)) as i64
            }
            Number::Decimal(v, scale) => (v / power_of_ten(scale as u32 - 6)) as i64,
            Number::Micros(v) => v,
        })
    }
}

/// `exponent` is at most 38.
fn power_of_ten(exponent: u32) -> i128 {
    10i128.pow(exponent.min(38))
}

/// Without the whitespace and control characters at the ends.
fn trim(text: &str) -> &str {
    text.trim_matches(|c: char| c.is_ascii_control() || c == ' ')
}

/// With `fraction`, the digits after a point are checked and dropped.
fn parse_integer(text: &str, fraction: bool) -> Option<i64> {
    let text = trim(text);
    let (negative, digits) = match text.as_bytes().first()? {
        b'-' => (true, &text[1..]),
        b'+' => (false, &text[1..]),
        _ => (false, text),
    };
    let integral = match digits.split_once('.') {
        Some((integral, rest)) if fraction && rest.bytes().all(|b| b.is_ascii_digit()) => integral,
        Some(_) => return None,
        None if digits.is_empty() => return None,
        None => digits,
    };
    let mut value = 0i64;
    for b in integral.bytes() {
        if !b.is_ascii_digit() {
            return None;
        }
        // Downwards, since the least integer has no positive counterpart.
        value = value.checked_mul(10)?.checked_sub((b - b'0').into())?;
    }
    if negative {
        Some(value)
    } else {
        value.checked_neg()
    }
}

fn parse_float<T: std::str::FromStr + From<f32>>(text: &str) -> Converted<T> {
    let text = trim(text);
    // Java takes a sign before this one.
    let text = match text {
        "+NaN" | "-NaN" => "NaN",
        text => text,
    };
    let special = match text.to_ascii_lowercase().as_str() {
        "inf" | "+inf" | "infinity" | "+infinity" => Some(f32::INFINITY),
        "-inf" | "-infinity" => Some(f32::NEG_INFINITY),
        "nan" => Some(f32::NAN),
        _ => None,
    };
    if let Some(value) = special {
        return Ok(value.into());
    }
    // Java's suffixes for literals.
    let number = text.strip_suffix(['d', 'D', 'f', 'F']).unwrap_or(text);
    let is_number = |b: u8| b.is_ascii_digit() || matches!(b, b'.' | b'e' | b'E' | b'+' | b'-');
    if !number.bytes().all(is_number) {
        return Err(Invalid::Malformed);
    }
    number.parse().map_err(|_| Invalid::Malformed)
}

fn parse_boolean(text: &str) -> Converted<bool> {
    match trim(text).to_ascii_lowercase().as_str() {
        "t" | "true" | "y" | "yes" | "1" => Ok(true),
        "f" | "false" | "n" | "no" | "0" => Ok(false),
        _ => Err(Invalid::Malformed),
    }
}

/// A number with an optional exponent, rounded half up to `scale`.
pub(crate) fn parse_decimal(text: &str, precision: u8, scale: i8) -> Converted<i128> {
    let mut ascii = String::new();
    let mut text = trim(text);
    if !text.is_ascii() {
        ascii.extend(text.chars().map(ascii_digit));
        text = &ascii;
    }
    let (number, exponent) = match text.split_once(['e', 'E']) {
        Some((number, e)) => (number, e.parse::<i64>().map_err(|_| Invalid::Malformed)?),
        None => (text, 0),
    };
    let (negative, number) = match number.as_bytes().first() {
        Some(b'-') => (true, &number[1..]),
        Some(b'+') => (false, &number[1..]),
        _ => (false, number),
    };
    let (integral, fraction) = number.split_once('.').unwrap_or((number, ""));
    let digits = || integral.bytes().chain(fraction.bytes());
    if integral.is_empty() && fraction.is_empty() || !digits().all(|b| b.is_ascii_digit()) {
        return Err(Invalid::Malformed);
    }
    // That of Java's `BigDecimal`, which is an `int`.
    let from_scale = fraction.len() as i64 - exponent;
    if i32::try_from(from_scale).is_err() {
        return Err(Invalid::Malformed);
    }
    let digits = digits()
        .skip_while(|b| *b == b'0')
        .map(|b| i128::from(b - b'0'));
    let digits: Vec<i128> = digits.collect();
    // How many digits there are before the last one that is kept.
    let kept = digits.len() as i64 - from_scale + i64::from(scale);
    // The limit holds for zeros too.
    if digits.is_empty() && from_scale < -37 {
        return Err(Invalid::Overflow);
    }
    if digits.is_empty() || kept < 0 {
        return Ok(0);
    }
    if kept > i64::from(precision) {
        return Err(Invalid::Overflow);
    }
    let digit = |i: usize| digits.get(i).copied().unwrap_or(0);
    let value = (0..kept as usize).fold(0, |value, i| value * 10 + digit(i));
    let value = value + i128::from(digit(kept as usize) >= 5);
    if value >= power_of_ten(precision.into()) {
        return Err(Invalid::Overflow);
    }
    Ok(if negative { -value } else { value })
}

/// The digit that a digit of another script is, as far as Java knows.
fn ascii_digit(c: char) -> char {
    const ZEROS: [u32; 19] = [
        0x660, 0x6F0, 0x7C0, 0x966, 0x9E6, 0xA66, 0xAE6, 0xB66, 0xBE6, 0xC66, 0xCE6, 0xD66, 0xE50,
        0xED0, 0xF20, 0x1040, 0x17E0, 0x1810, 0xFF10,
    ];
    let digit = ZEROS.iter().find_map(|zero| {
        let digit = u32::from(c).checked_sub(*zero)?;
        char::from_digit(digit, 10)
    });
    digit.unwrap_or(c)
}

/// Takes a sign from the front of the year.
fn year_sign(text: &str) -> (i32, &str) {
    match text.as_bytes().first() {
        Some(b'-') => (-1, &text[1..]),
        Some(b'+') => (1, &text[1..]),
        _ => (1, text),
    }
}

/// A number of `digits` digits.
fn number(text: &str, digits: std::ops::RangeInclusive<usize>) -> Option<u32> {
    let valid = digits.contains(&text.len()) && text.bytes().all(|b| b.is_ascii_digit());
    valid.then(|| text.parse().ok()).flatten()
}

/// `yyyy[-[m]m[-[d]d]]`.
fn year_month_day(text: &str, sign: i32, year_digits: usize) -> Option<NaiveDate> {
    let mut parts = text.split('-');
    let year = number(parts.next()?, 4..=year_digits)?;
    let month = parts.next().map_or(Some(1), |m| number(m, 1..=2))?;
    let day = parts.next().map_or(Some(1), |d| number(d, 1..=2))?;
    if parts.next().is_some() {
        return None;
    }
    NaiveDate::from_ymd_opt(sign * year as i32, month, day)
}

/// What follows a space or a `T` after a whole date does not matter.
pub(crate) fn parse_date(text: &str) -> Option<NaiveDate> {
    let (sign, text) = year_sign(trim(text));
    let date = match text.split_once([' ', 'T']) {
        Some((date, _)) if date.matches('-').count() == 2 => date,
        Some(_) => return None,
        None => text,
    };
    year_month_day(date, sign, 7)
}

/// `yyyy[-[m]m[-[d]d[( |T)[h]h[:[m]m[:[s]s[.fraction][zone]]]]]]`, where a time alone is one of today.
/// Without a `zone` the result is that of a `timestamp_ntz`, which ignores the one in the text and
/// needs a date.
pub(crate) fn parse_timestamp(text: &str, zone: Option<&Zone>) -> Option<i64> {
    let text = trim(text);
    let (sign, rest) = year_sign(text);
    let (date, time) = match rest.split_once([' ', 'T']) {
        Some(("", time)) if text.starts_with('T') => (None, Some(time)),
        Some((date, time)) if date.matches('-').count() == 2 => (Some(date), Some(time)),
        _ if rest == text && rest.split(['.', '+']).next()?.contains(':') => (None, Some(text)),
        Some(_) => return None,
        None => (Some(rest), None),
    };
    let mut named = None;
    let time = match time {
        None => chrono::NaiveTime::MIN,
        Some(time) => {
            let (hour, rest) = time.split_once(':').unwrap_or((time, ""));
            let (minute, rest) = match time.contains(':') {
                true => rest.split_once(':').unwrap_or((rest, "0")),
                false => ("0", "0"),
            };
            let end = rest.find(|c: char| !c.is_ascii_digit());
            let (second, mut rest) = rest.split_at(end.unwrap_or(rest.len()));
            let mut micros = 0;
            if let Some(fraction) = rest.strip_prefix('.') {
                let end = fraction.find(|c: char| !c.is_ascii_digit());
                let (digits, zone) = fraction.split_at(end.unwrap_or(fraction.len()));
                let digits = &digits[..digits.len().min(6)];
                // Further digits are dropped.
                micros = format!("{digits:0<6}").parse().ok()?;
                rest = zone;
            }
            if !rest.is_empty() {
                named = Some(rest.trim());
            }
            let part = |text: &str| number(text, 1..=2);
            let (hour, minute, second) = (part(hour)?, part(minute)?, part(second)?);
            chrono::NaiveTime::from_hms_micro_opt(hour, minute, second, micros)?
        }
    };
    let named = match named {
        Some(id) => Some(zone_id(id)?),
        None => None,
    };
    let named = match &named {
        Some(id) => Some(Zone::parse(Some(id)).ok()?),
        None => None,
    };
    let Some(zone) = zone else {
        let date = year_month_day(date?, sign, 6)?;
        return Some(date.and_time(time).and_utc().timestamp_micros());
    };
    let zone = named.as_ref().unwrap_or(zone);
    let date = match date {
        Some(date) => year_month_day(date, sign, 6)?,
        None => zone.at(chrono::Utc::now().naive_utc()).local.date(),
    };
    let time = zone.at_local(date.and_time(time)).utc();
    Some(time.and_utc().timestamp_micros())
}

/// Java's identifiers of time zones, as those of [`Zone`].
fn zone_id(id: &str) -> Option<String> {
    let short = [
        ("ACT", "Australia/Darwin"),
        ("AET", "Australia/Sydney"),
        ("AGT", "America/Argentina/Buenos_Aires"),
        ("ART", "Africa/Cairo"),
        ("AST", "America/Anchorage"),
        ("BET", "America/Sao_Paulo"),
        ("BST", "Asia/Dhaka"),
        ("CAT", "Africa/Harare"),
        ("CNT", "America/St_Johns"),
        ("CST", "America/Chicago"),
        ("CTT", "Asia/Shanghai"),
        ("EAT", "Africa/Addis_Ababa"),
        ("ECT", "Europe/Paris"),
        ("IET", "America/Indiana/Indianapolis"),
        ("IST", "Asia/Kolkata"),
        ("JST", "Asia/Tokyo"),
        ("MIT", "Pacific/Apia"),
        ("NET", "Asia/Yerevan"),
        ("NST", "Pacific/Auckland"),
        ("PLT", "Asia/Karachi"),
        ("PNT", "America/Phoenix"),
        ("PRT", "America/Puerto_Rico"),
        ("PST", "America/Los_Angeles"),
        ("SST", "Pacific/Guadalcanal"),
        ("VST", "Asia/Ho_Chi_Minh"),
        ("EST", "-05:00"),
        ("MST", "-07:00"),
        ("HST", "-10:00"),
        ("Z", "UTC"),
    ];
    if let Some((_, zone)) = short.iter().find(|(name, _)| *name == id) {
        return Some(zone.to_string());
    }
    let prefixes = ["UTC", "GMT", "UT"];
    let offset = prefixes
        .iter()
        .find_map(|p| id.strip_prefix(p))
        .filter(|rest| rest.starts_with(['+', '-']))
        .unwrap_or(id);
    let (sign, digits) = match offset.split_at_checked(1)? {
        (sign @ ("+" | "-"), digits) => (sign, digits),
        _ => return Some(id.to_string()),
    };
    // Minutes and seconds have two digits, except that Spark takes `+08:1`.
    let parts: Vec<&str> = match (digits.contains(':'), digits.len()) {
        (true, _) => digits.split(':').collect(),
        (false, 1 | 2) => vec![digits],
        (false, 4) => vec![&digits[..2], &digits[2..]],
        (false, 6) => vec![&digits[..2], &digits[2..4], &digits[4..]],
        _ => return None,
    };
    let least = if parts.len() == 2 { 1 } else { 2 };
    let part = |i: usize, least| parts.get(i).map_or(Some(0), |p| number(p, least..=2));
    let (hours, minutes, seconds) = (part(0, 1)?, part(1, least)?, part(2, 2)?);
    let within = hours * 3600 + minutes * 60 + seconds <= 18 * 3600;
    let valid = parts.len() <= 3 && minutes < 60 && seconds < 60 && within;
    // Offsets with seconds are those from before there were time zones, which chrono does not read.
    (valid && seconds == 0).then(|| format!("{sign}{hours:02}:{minutes:02}"))
}

/// `Double.toString`, given the shortest digits that are the value, as `1.5e3`.
pub(crate) fn write_double(value: f64, digits: &str, out: &mut String) -> Result<()> {
    if value.is_nan() {
        out.push_str("NaN");
    } else if value.is_infinite() {
        out.push_str(if value > 0.0 { "Infinity" } else { "-Infinity" });
    } else if value == 0.0 || (1e-3..1e7).contains(&value.abs()) {
        let exponent = digits.rsplit_once('e').map_or("0", |(_, e)| e);
        let exponent: i32 = exponent.parse().unwrap_or(0);
        let mantissa = digits.split('e').next().unwrap_or(digits);
        let fraction = mantissa.split_once('.').map_or(0, |(_, f)| f.len() as i32);
        let precision = (fraction - exponent).max(1) as usize;
        // With as many digits as the shortest has, a float is the same as the double it widens to.
        write!(out, "{value:.precision$}")?;
    } else {
        // Java has at least two digits, and those that are the closest.
        let digits = match digits.contains('.') {
            true => digits.to_string(),
            false => format!("{value:.1e}"),
        };
        out.push_str(&digits.replace('e', "E"));
    }
    Ok(())
}

/// `BigDecimal.toString`, which has an exponent for small numbers.
fn write_big_decimal(value: i128, scale: i8, out: &mut String) -> Result<()> {
    let digits = value.unsigned_abs().to_string();
    let scale = i32::from(scale);
    let exponent = digits.len() as i32 - 1 - scale;
    if value < 0 {
        out.push('-');
    }
    if scale >= 0 && exponent >= -6 {
        let digits = format!("{digits:0>width$}", width = scale as usize + 1);
        let (integral, fraction) = digits.split_at(digits.len() - scale as usize);
        let point = if fraction.is_empty() { "" } else { "." };
        write!(out, "{integral}{point}{fraction}")?;
    } else {
        let (first, rest) = digits.split_at(1);
        let point = if rest.is_empty() { "" } else { "." };
        write!(out, "{first}{point}{rest}E{exponent:+}")?;
    }
    Ok(())
}

/// Writes the date that is a number of days after 1970-01-01. Spark's years have up to 7 digits, and
/// chrono's only 6.
fn write_date(days: i64, out: &mut String) -> Result<()> {
    // http://howardhinnant.github.io/date_algorithms.html#civil_from_days
    let days = days + 719_468;
    let era = days.div_euclid(146_097);
    let day_of_era = days.rem_euclid(146_097);
    let year_of_era =
        (day_of_era - day_of_era / 1460 + day_of_era / 36_524 - day_of_era / 146_096) / 365;
    let day_of_year = day_of_era - (365 * year_of_era + year_of_era / 4 - year_of_era / 100);
    let month = (5 * day_of_year + 2) / 153;
    let day = day_of_year - (153 * month + 2) / 5 + 1;
    let month = if month < 10 { month + 3 } else { month - 9 };
    let year = year_of_era + era * 400 + i64::from(month <= 2);
    let sign = match year {
        10_000.. => "+",
        0.. => "",
        _ => "-",
    };
    write!(out, "{sign}{:04}-{month:02}-{day:02}", year.abs())?;
    Ok(())
}

/// The fields that the type of an interval literal has are not known here, so that `INTERVAL 1 DAY`
/// is written with its hours too.
/// The parts of an interval that are not 0, such as `1 years 2 months 7.5 seconds`.
fn write_calendar_interval(value: IntervalMonthDayNano, out: &mut String) -> Result<()> {
    let micros = value.nanoseconds / 1000;
    let minutes = micros / 60_000_000;
    let parts = [
        (i64::from(value.months / 12), "years"),
        (i64::from(value.months % 12), "months"),
        (i64::from(value.days), "days"),
        (minutes / 60, "hours"),
        (minutes % 60, "minutes"),
    ];
    let start = out.len();
    for (value, unit) in parts.iter().filter(|(value, _)| *value != 0) {
        write!(out, "{value} {unit} ")?;
    }
    let micros = micros % 60_000_000;
    if micros != 0 || out.len() == start {
        let sign = if micros < 0 { "-" } else { "" };
        let (seconds, fraction) = (micros.abs() / 1_000_000, micros.abs() % 1_000_000);
        let text = format!("{sign}{seconds}.{fraction:06}");
        let text = text.trim_end_matches('0').trim_end_matches('.');
        write!(out, "{text} seconds")?;
    }
    out.truncate(out.trim_end().len());
    Ok(())
}

fn write_day_time_interval(micros: i64, out: &mut String) -> Result<()> {
    let sign = if micros < 0 { "-" } else { "" };
    let micros = micros.unsigned_abs();
    let (seconds, fraction) = (micros / 1_000_000, micros % 1_000_000);
    let (days, hours) = (seconds / 86_400, seconds / 3600 % 24);
    let (minutes, seconds) = (seconds / 60 % 60, seconds % 60);
    write!(
        out,
        "INTERVAL '{sign}{days} {hours:02}:{minutes:02}:{seconds:02}"
    )?;
    if fraction > 0 {
        let fraction = format!("{fraction:06}");
        write!(out, ".{}", fraction.trim_end_matches('0'))?;
    }
    out.push_str("' DAY TO SECOND");
    Ok(())
}

/// Writes a local time in microseconds, without zeros at the end of the fraction.
fn write_timestamp(micros: i64, out: &mut String) -> Result<()> {
    let seconds = micros.div_euclid(MICROS);
    write_date(seconds.div_euclid(86_400), out)?;
    let second = seconds.rem_euclid(86_400);
    write!(
        out,
        " {:02}:{:02}:{:02}",
        second / 3600,
        second / 60 % 60,
        second % 60
    )?;
    let fraction = micros.rem_euclid(MICROS);
    if fraction > 0 {
        let fraction = format!("{fraction:06}");
        write!(out, ".{}", fraction.trim_end_matches('0'))?;
    }
    Ok(())
}
