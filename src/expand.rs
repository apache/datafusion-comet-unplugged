// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Functions that [`crate::sql`] and [`crate::connect`] plan as other expressions: those that only
//! combine other functions, and those whose type or value depends on the session's settings, such as
//! its time zone.

use std::sync::Arc;

use datafusion::arrow::compute::can_cast_types;
use datafusion::arrow::datatypes::{DataType, Field, TimeUnit};
use datafusion::common::config::ConfigOptions;
use datafusion::common::{plan_err, DFSchema, Result, ScalarValue};
use datafusion::functions::expr_fn::{coalesce, current_date, date_part, now, nullif};
use datafusion::logical_expr::planner::{ContextProvider, PlannerResult};
use datafusion::logical_expr::{
    binary_expr, cast, lit, Case, Expr, ExprSchemable, LogicalPlan, Operator, ScalarUDF,
};
use datafusion_spark_sql::planner::{Generated, PivotClause, PlannerExtension, UnpivotClause};

use crate::connect::catalog_string;
use crate::generate::{Generator, GENERATORS};
use crate::{collections, csv, interval, json, pivot, strings, time, try_arithmetic};

/// Plans the functions of this module. Each has no entry among the functions of the session, except
/// for those in [`ARGUMENTS`].
#[derive(Debug)]
pub struct Expander;

const FUNCTIONS: &[&str] = &[
    "abs",
    "array_append",
    "array_prepend",
    "concat",
    "convert_timezone",
    "curdate",
    "current_catalog",
    "current_database",
    "current_schema",
    "current_timestamp",
    "current_timezone",
    "date_part",
    "datepart",
    "day",
    "dayofmonth",
    "dayofyear",
    "decode",
    "date_diff",
    "datediff",
    "e",
    "from_csv",
    "from_json",
    "isnotnull",
    "isnull",
    "json_array_length",
    "json_object_keys",
    "localtimestamp",
    "make_timestamp",
    "make_timestamp_ltz",
    "map_contains_key",
    "uniform",
    "month",
    "now",
    "nullifzero",
    "quarter",
    "schema_of_csv",
    "schema_of_json",
    "timestamp_micros",
    "timestamp_millis",
    "timestamp_seconds",
    "timestampadd",
    "timestampdiff",
    "timediff",
    "to_csv",
    "to_json",
    "to_timestamp",
    "to_timestamp_ltz",
    "to_unix_timestamp",
    "sign",
    "signum",
    "try_add",
    "try_divide",
    "try_make_timestamp",
    "try_make_timestamp_ltz",
    "try_mod",
    "try_multiply",
    "try_subtract",
    "try_to_timestamp",
    "try_validate_utf8",
    "typeof",
    "unix_timestamp",
    "validate_utf8",
    "weekofyear",
    "year",
    "zeroifnull",
];

/// A type that Spark casts an argument to, where the function that is registered does not.
#[derive(Clone, Copy)]
enum To {
    Date,
    Timestamp,
    /// A `TIMESTAMP`, also from a `TIMESTAMP_NTZ`.
    Instant,
    Int,
    /// A string, if it is a number, a boolean or a time.
    Text,
    /// An array of strings.
    Texts,
}

const TEXT: &[To] = &[To::Text, To::Text, To::Text];

const ARGUMENTS: &[(&str, &[To])] = &[
    ("add_months", &[To::Date, To::Int]),
    ("trunc", &[To::Date, To::Text]),
    ("date_trunc", &[To::Text, To::Instant]),
    ("array_join", &[To::Texts, To::Text, To::Text]),
    ("ascii", TEXT),
    ("bit_length", TEXT),
    ("btrim", TEXT),
    ("char_length", TEXT),
    ("character_length", TEXT),
    ("contains", TEXT),
    ("date_add", &[To::Date, To::Int]),
    ("date_sub", &[To::Date, To::Int]),
    ("dateadd", &[To::Date, To::Int]),
    ("dayofweek", &[To::Date]),
    ("endswith", TEXT),
    ("hour", &[To::Timestamp]),
    ("initcap", TEXT),
    ("instr", TEXT),
    ("last_day", &[To::Date]),
    ("lcase", TEXT),
    ("left", &[To::Text]),
    ("len", TEXT),
    ("length", TEXT),
    ("levenshtein", TEXT),
    ("lower", TEXT),
    ("lpad", &[To::Text]),
    ("ltrim", TEXT),
    ("minute", &[To::Timestamp]),
    ("octet_length", TEXT),
    ("repeat", &[To::Text]),
    ("replace", TEXT),
    ("right", &[To::Text]),
    ("rpad", &[To::Text]),
    ("rtrim", TEXT),
    ("second", &[To::Timestamp]),
    ("soundex", TEXT),
    ("split", &[To::Text]),
    ("startswith", TEXT),
    ("substr", &[To::Text]),
    ("substring", &[To::Text]),
    ("substring_index", &[To::Text, To::Text, To::Int]),
    ("translate", TEXT),
    ("trim", TEXT),
    ("ucase", TEXT),
    ("upper", TEXT),
    ("weekday", &[To::Date]),
];

impl PlannerExtension for Expander {
    fn has_function(&self, name: &str) -> bool {
        FUNCTIONS.contains(&name) || ARGUMENTS.iter().any(|(n, _)| *n == name)
    }

    fn plan_function(
        &self,
        name: &str,
        args: Vec<Expr>,
        schema: &DFSchema,
        options: &ConfigOptions,
    ) -> Result<PlannerResult<Vec<Expr>>> {
        let call = Call {
            name,
            schema,
            options,
        };
        // `dateadd(DAY, 1, time)` is `timestampadd`.
        if args.len() == 3 && ["date_add", "dateadd", "date_diff", "datediff"].contains(&name) {
            return Ok(PlannerResult::Planned(call.with_unit(args)?));
        }
        if let Some((_, types)) = ARGUMENTS.iter().find(|(n, _)| *n == name) {
            let mut args = args;
            for (arg, to) in args.iter_mut().zip(*types) {
                *arg = call.argument(arg.clone(), *to)?;
            }
            return Ok(PlannerResult::Original(args));
        }
        call.expand(args)
    }

    fn is_generator(&self, name: &str) -> bool {
        GENERATORS.contains(&name)
    }

    fn plan_generator(
        &self,
        name: &str,
        args: Vec<Expr>,
        outer: bool,
        input: LogicalPlan,
        context: &dyn ContextProvider,
    ) -> Result<Generated> {
        let functions = |name: &str| context.get_function_meta(name);
        let generator = Generator::try_new(name, args, input.schema(), &functions)?;
        let Some(generator) = generator else {
            return plan_err!("{name} is not a generator");
        };
        let generator = if outer {
            generator.or_null()
        } else {
            generator
        };
        let (plan, columns) = generator.unnest(input, &functions)?;
        Ok(Generated { plan, columns })
    }

    fn plan_pivot(
        &self,
        input: &LogicalPlan,
        clause: &PivotClause,
        options: &ConfigOptions,
    ) -> Result<Option<LogicalPlan>> {
        pivot::pivot(input.clone(), clause.clone(), options).map(Some)
    }

    fn plan_unpivot(
        &self,
        input: &LogicalPlan,
        clause: &UnpivotClause,
    ) -> Result<Option<LogicalPlan>> {
        pivot::unpivot(input.clone(), clause.clone()).map(Some)
    }
}

struct Call<'a> {
    name: &'a str,
    schema: &'a DFSchema,
    options: &'a ConfigOptions,
}

/// The part of a date or time that a function returns.
fn part_of(function: &str) -> Option<&'static str> {
    Some(match function {
        "year" => "year",
        "month" => "month",
        "day" | "dayofmonth" => "day",
        "dayofyear" => "doy",
        "quarter" => "quarter",
        "weekofyear" => "week",
        _ => return None,
    })
}

impl Call<'_> {
    fn type_of(&self, e: &Expr) -> Result<DataType> {
        e.get_type(self.schema)
    }

    fn time_zone(&self) -> Arc<str> {
        let zone = self.options.execution.time_zone.as_ref();
        zone.map_or("UTC", |z| z.as_str()).into()
    }

    /// The type of `TIMESTAMP`.
    fn timestamp(&self) -> DataType {
        DataType::Timestamp(TimeUnit::Microsecond, Some(self.time_zone()))
    }

    /// `timestampadd(unit, quantity, time)` or `timestampdiff(unit, start, end)`.
    fn with_unit(&self, args: Vec<Expr>) -> Result<Expr> {
        let [unit, second, third] = self.take(args)?;
        let time = |e: Expr| match self.type_of(&e)? {
            DataType::Null => Ok(cast(e, self.timestamp())),
            _ => self.argument(e, To::Timestamp),
        };
        let third = time(third)?;
        Ok(
            if matches!(
                self.name,
                "timestampdiff" | "timediff" | "date_diff" | "datediff"
            ) {
                let second = time(second)?;
                interval::timestampdiff().call(vec![unit, second, third])
            } else {
                interval::timestampadd().call(vec![unit, second, third])
            },
        )
    }

    fn argument(&self, arg: Expr, to: To) -> Result<Expr> {
        let given = self.type_of(&arg)?;
        let is_time = matches!(given, DataType::Date32 | DataType::Timestamp(..));
        Ok(match to {
            To::Date
                if given != DataType::Date32
                    && (is_time || given.is_string() || given.is_null()) =>
            {
                cast(arg, DataType::Date32)
            }
            To::Timestamp if given.is_string() || given == DataType::Date32 => {
                cast(arg, self.timestamp())
            }
            To::Instant
                if given.is_string()
                    || given.is_null()
                    || matches!(
                        given,
                        DataType::Date32
                            | DataType::Timestamp(_, None)
                            | DataType::Timestamp(TimeUnit::Nanosecond, _)
                    ) =>
            {
                cast(arg, self.timestamp())
            }
            To::Int if given.is_string() || matches!(given, DataType::Int8 | DataType::Int16) => {
                cast(arg, DataType::Int32)
            }
            To::Text if given.is_numeric() || given == DataType::Boolean || is_time => {
                cast(arg, DataType::Utf8)
            }
            To::Texts if matches!(&given, DataType::List(f) if !f.data_type().is_string()) => {
                let item = Field::new_list_field(DataType::Utf8, true);
                cast(arg, DataType::List(Arc::new(item)))
            }
            _ => arg,
        })
    }

    fn wrong_number<T>(&self, given: usize) -> Result<T> {
        plan_err!(
            "[WRONG_NUM_ARGS.WITHOUT_SUGGESTION] The `{}` function cannot take {given} arguments. \
             SQLSTATE: 42605",
            self.name
        )
    }

    /// Spark's `uniform(min, max[, seed])`, which is `min + (max - min) * rand(seed)` of the
    /// type of `min` and `max`.
    fn uniform(&self, args: Vec<Expr>) -> Result<Expr> {
        let (min, max, seed) = match <[Expr; 3]>::try_from(args) {
            Ok([min, max, seed]) => (min, max, vec![seed]),
            Err(args) => {
                let [min, max] = self.take(args)?;
                (min, max, vec![])
            }
        };
        for (arg, name) in [(&min, "min"), (&max, "max")]
            .into_iter()
            .chain(seed.iter().zip(["seed"]))
        {
            if !arg.column_refs().is_empty() {
                return plan_err!(
                    "[DATATYPE_MISMATCH.NON_FOLDABLE_INPUT] Cannot resolve `uniform` due to data \
                     type mismatch: the input `{name}` should be a foldable integer or \
                     floating-point expression; however, got {arg}. SQLSTATE: 42K09"
                );
            }
        }
        let (low, high) = (self.type_of(&min)?, self.type_of(&max)?);
        if low.is_null() || high.is_null() {
            return Ok(lit(ScalarValue::Float64(None)));
        }
        let width = |t: &DataType| t.primitive_width().unwrap_or_default();
        let wider = |a: &DataType, b: &DataType| match width(a) > width(b) {
            true => a.clone(),
            false => b.clone(),
        };
        let to = match (&low, &high) {
            (l, h) if l.is_integer() && h.is_integer() => wider(l, h),
            (DataType::Float64, _) | (_, DataType::Float64) => DataType::Float64,
            (DataType::Float32, _) | (_, DataType::Float32) => DataType::Float32,
            (DataType::Decimal128(lp, ls), DataType::Decimal128(hp, hs)) => {
                match lp - *ls as u8 >= hp - *hs as u8 && ls >= hs && low != high {
                    true => low.clone(),
                    false => high.clone(),
                }
            }
            (_, DataType::Decimal128(..)) => high.clone(),
            (DataType::Decimal128(..), _) => low.clone(),
            _ => {
                return plan_err!(
                    "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] Cannot resolve `uniform` due to \
                     data type mismatch: `min` and `max` must be numeric, however they have the \
                     types {low} and {high}. SQLSTATE: 42K09"
                )
            }
        };
        let (min, max) = (cast(min, DataType::Float64), cast(max, DataType::Float64));
        let value = min.clone() + (max - min) * crate::functions::rand().call(seed);
        Ok(cast(value, to))
    }

    fn take<const N: usize>(&self, args: Vec<Expr>) -> Result<[Expr; N]> {
        <[Expr; N]>::try_from(args).or_else(|args| self.wrong_number(args.len()))
    }

    /// `function(args)`, whose timestamps in UTC become those of the session.
    fn timestamps(&self, function: &Arc<ScalarUDF>, args: Vec<Expr>) -> Expr {
        cast(function.call(args), self.timestamp())
    }

    fn expand(&self, args: Vec<Expr>) -> Result<PlannerResult<Vec<Expr>>> {
        let session = |value: &str| lit(value.to_string());
        if let Some(part) = part_of(self.name) {
            let [arg] = self.take(args)?;
            let given = self.type_of(&arg)?;
            if !(given.is_string() || given.is_null() || given.is_temporal()) {
                return self.mismatch(&given);
            }
            let arg = if given.is_string() || given.is_null() {
                cast(arg, DataType::Date32)
            } else {
                arg
            };
            return Ok(PlannerResult::Planned(date_part(lit(part), arg)));
        }
        let planned = match self.name {
            "isnull" => self.take::<1>(args)?[0].clone().is_null(),
            "isnotnull" => self.take::<1>(args)?[0].clone().is_not_null(),
            "nullifzero" => {
                let [arg] = self.take(args)?;
                let given = self.type_of(&arg)?;
                let zero = if given.is_numeric() {
                    cast(lit(0), given)
                } else {
                    lit(0)
                };
                nullif(arg, zero)
            }
            "zeroifnull" => {
                let [arg] = self.take(args)?;
                coalesce(vec![arg, lit(0)])
            }
            "typeof" => {
                let [arg] = self.take(args)?;
                lit(catalog_string(&self.type_of(&arg)?))
            }
            "e" => {
                self.take::<0>(args)?;
                lit(std::f64::consts::E)
            }
            "current_catalog" => {
                self.take::<0>(args)?;
                session(&self.options.catalog.default_catalog)
            }
            "current_database" | "current_schema" => {
                self.take::<0>(args)?;
                session(&self.options.catalog.default_schema)
            }
            "current_timezone" => {
                self.take::<0>(args)?;
                session(&self.time_zone())
            }
            "now" | "current_timestamp" => {
                self.take::<0>(args)?;
                cast(now(), self.timestamp())
            }
            "curdate" => {
                self.take::<0>(args)?;
                current_date()
            }
            "localtimestamp" => {
                self.take::<0>(args)?;
                let local = DataType::Timestamp(TimeUnit::Microsecond, None);
                cast(cast(now(), self.timestamp()), local)
            }
            "validate_utf8" | "try_validate_utf8" => {
                let [arg] = self.take(args)?;
                // Our strings are always valid, so this looks at the bytes that one is cast from.
                let arg = match arg {
                    Expr::Cast(c) if c.field.data_type() == &DataType::Utf8 => *c.expr,
                    arg => arg,
                };
                let function = match self.name {
                    "validate_utf8" => strings::validate_utf8(),
                    _ => strings::try_validate_utf8(),
                };
                function.call(vec![arg])
            }
            "to_csv" | "from_csv" | "schema_of_csv" => {
                csv::plan(self.name, args, self.schema, self.options)?
            }
            "to_json" | "from_json" | "schema_of_json" | "json_array_length"
            | "json_object_keys" => json::plan(self.name, args, self.schema, self.options)?,
            "array_append" | "array_prepend" => {
                let [array, item] = self.take(args)?;
                let (array, item) =
                    collections::with_common_item(self.name, array, item, self.schema)?;
                let function = match self.name {
                    "array_append" => collections::array_append(),
                    _ => collections::array_prepend(),
                };
                function.call(vec![array, item])
            }
            "abs" | "sign" | "signum" => {
                let [arg] = self.take(args)?;
                let given = self.type_of(&arg)?;
                if !interval::is_interval(&given) {
                    let arg = match given.is_string() || given.is_null() {
                        true => cast(arg, DataType::Float64),
                        false => arg,
                    };
                    return Ok(PlannerResult::Original(vec![arg]));
                }
                let function = match self.name {
                    "abs" => interval::abs(),
                    _ => interval::sign(),
                };
                function.call(vec![arg])
            }
            "date_diff" | "datediff" => return Ok(PlannerResult::Original(args)),
            "timestampadd" | "timestampdiff" | "timediff" => self.with_unit(args)?,
            "concat" => return collections::concat_arrays(args, self.schema),
            "decode" if args.len() != 2 => self.decode_cases(args)?,
            "uniform" => self.uniform(args)?,
            "map_contains_key" => {
                let [map, key] = self.take(args)?;
                collections::map_contains_key(map, key, self.schema)?
            }
            "date_part" | "datepart" => {
                let [part, time] = self.take(args)?;
                return self.date_part(part, time);
            }
            "timestamp_seconds" => self.timestamps(&time::timestamp_seconds(), args),
            "timestamp_millis" => self.timestamps(&time::timestamp_millis(), args),
            "timestamp_micros" => self.timestamps(&time::timestamp_micros(), args),
            "to_timestamp" | "to_timestamp_ltz" => self.timestamps(&time::parse(false), args),
            "try_to_timestamp" => self.timestamps(&time::parse(true), args),
            "make_timestamp" | "make_timestamp_ltz" => self.timestamps(&time::make(false), args),
            "try_make_timestamp" | "try_make_timestamp_ltz" => {
                self.timestamps(&time::make(true), args)
            }
            "unix_timestamp" | "to_unix_timestamp" => {
                let args = if args.is_empty() && self.name == "unix_timestamp" {
                    vec![now()]
                } else {
                    args
                };
                time::unix_timestamp().call(args)
            }
            "convert_timezone" => {
                let mut args = args;
                if args.len() == 2 {
                    args.insert(0, lit(self.time_zone().to_string()));
                }
                time::convert_timezone().call(args)
            }
            "try_add" | "try_subtract" | "try_multiply" | "try_divide" | "try_mod" => {
                let [left, right] = self.take(args)?;
                try_arithmetic::plan(self.name, left, right, self.schema)?
            }
            _ => return Ok(PlannerResult::Original(args)),
        };
        Ok(PlannerResult::Planned(planned))
    }

    fn mismatch<T>(&self, given: &DataType) -> Result<T> {
        plan_err!(
            "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] Cannot resolve `{}` due to data type \
             mismatch: it does not take {}. SQLSTATE: 42K09",
            self.name,
            catalog_string(given)
        )
    }

    /// `decode(value, search, result, ..[, default])`, in which NULL is equal to NULL.
    fn decode_cases(&self, args: Vec<Expr>) -> Result<Expr> {
        if args.len() < 2 {
            return self.wrong_number(args.len());
        }
        let mut args = args.into_iter();
        let value = args.next().expect("there are at least three arguments");
        let mut cases = vec![];
        let mut default = None;
        while let Some(search) = args.next() {
            let Some(result) = args.next() else {
                default = Some(Box::new(search));
                break;
            };
            let same = binary_expr(value.clone(), Operator::IsNotDistinctFrom, search);
            cases.push((Box::new(same), Box::new(result)));
        }
        Ok(Expr::Case(Case::new(None, cases, default)))
    }

    /// The seconds of a time have a fraction, which those of `second` do not.
    fn date_part(&self, part: Expr, time: Expr) -> Result<PlannerResult<Vec<Expr>>> {
        let seconds = matches!(
            &part,
            Expr::Literal(ScalarValue::Utf8(Some(p)), _)
                if matches!(p.to_lowercase().as_str(), "s" | "sec" | "second" | "seconds" | "secs")
        );
        let given = self.type_of(&time)?;
        let time = if given.is_string() {
            cast(time, self.timestamp())
        } else {
            time
        };
        let is_time = given.is_string() || matches!(given, DataType::Timestamp(..));
        Ok(if seconds && is_time {
            PlannerResult::Planned(time::seconds().call(vec![time]))
        } else {
            PlannerResult::Original(vec![part, time])
        })
    }
}

/// Casts `e` to `to`, if it is not of that type.
pub fn cast_to(e: Expr, to: &DataType, schema: &DFSchema) -> Result<Expr> {
    let from = e.get_type(schema)?;
    if &from == to {
        return Ok(e);
    }
    if !can_cast_types(&from, to) {
        return plan_err!(
            "[DATATYPE_MISMATCH] cannot cast {} to {}. SQLSTATE: 42K09",
            catalog_string(&from),
            catalog_string(to)
        );
    }
    Ok(cast(e, to.clone()))
}
