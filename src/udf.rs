// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! A short way to define the many scalar functions that work on arrays of simple types.

use std::hash::{Hash, Hasher};
use std::sync::Arc;

use datafusion::arrow::array::{Array, ArrayRef};
use datafusion::arrow::datatypes::{DataType, TimeUnit};
use datafusion::common::{plan_err, Result, ScalarValue};
use datafusion::logical_expr::{
    ColumnarValue, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, Volatility,
};

/// The type of an argument, and what Spark casts to it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Arg {
    /// A string, or any value that is not nested, as a string.
    Text,
    Binary,
    Boolean,
    Int,
    Long,
    Double,
    /// `DECIMAL(p, s)`.
    Decimal(u8, i8),
    /// A string, a date or a timestamp, which stays what it is.
    Time,
    /// A value of any type, which stays what it is.
    Any,
}

impl Arg {
    fn coerce(self, name: &str, given: &DataType) -> Result<DataType> {
        use DataType::*;
        let simple = given.is_string()
            || given.is_numeric()
            || given.is_null()
            || matches!(given, Boolean | Date32 | Timestamp(..));
        let number = given.is_string() || given.is_numeric() || given.is_null();
        let binary = matches!(given, Binary | LargeBinary | BinaryView);
        let to = match self {
            Arg::Any => Some(given.clone()),
            Arg::Text => (simple || binary).then_some(Utf8),
            Arg::Binary => (given.is_string() || given.is_null() || binary).then_some(Binary),
            Arg::Boolean => {
                (given.is_string() || given.is_null() || given == &Boolean).then_some(Boolean)
            }
            Arg::Int => number.then_some(Int32),
            Arg::Long => number.then_some(Int64),
            Arg::Double => number.then_some(Float64),
            Arg::Decimal(p, s) => number.then_some(Decimal128(p, s)),
            Arg::Time => match given {
                Date32 | Date64 => Some(Date32),
                Timestamp(_, tz) => Some(Timestamp(TimeUnit::Microsecond, tz.clone())),
                t if t.is_string() => Some(Utf8),
                Null => Some(Timestamp(TimeUnit::Microsecond, None)),
                _ => None,
            },
        };
        match to {
            Some(to) => Ok(to),
            None => plan_err!(
                "[DATATYPE_MISMATCH.UNEXPECTED_INPUT_TYPE] Cannot resolve `{name}` due to data \
                 type mismatch: it does not take {given}. SQLSTATE: 42K09"
            ),
        }
    }
}

/// A call of a [`Function`]. Arguments that are constant are arrays too.
pub struct Call<'a> {
    pub args: Vec<ArrayRef>,
    pub rows: usize,
    pub return_type: &'a DataType,
    pub ansi: bool,
    /// The session's time zone.
    pub zone: Option<&'a str>,
}

impl Call<'_> {
    /// Whether any argument is NULL in a row, for which most functions return NULL.
    pub fn any_null(&self, row: usize) -> bool {
        self.args
            .iter()
            .any(|a| a.data_type().is_null() || a.is_null(row))
    }
}

type Invoke = fn(&Call) -> Result<ArrayRef>;
type Returns = fn(&[DataType]) -> Result<DataType>;

/// A scalar function.
pub struct Function {
    name: &'static str,
    args: &'static [Arg],
    /// How many arguments the function needs. The rest are optional.
    required: usize,
    returns: Returns,
    invoke: Invoke,
    signature: Signature,
}

impl std::fmt::Debug for Function {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        f.write_str(self.name)
    }
}

/// No two functions have the same name.
impl PartialEq for Function {
    fn eq(&self, other: &Self) -> bool {
        self.name == other.name
    }
}

impl Eq for Function {}

impl Hash for Function {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.name.hash(state);
    }
}

/// Defines a function. The last `optional` of `args` may be left out.
pub fn function(
    name: &'static str,
    args: &'static [Arg],
    optional: usize,
    returns: Returns,
    invoke: Invoke,
) -> Arc<ScalarUDF> {
    Arc::new(ScalarUDF::new_from_impl(Function {
        name,
        args,
        required: args.len() - optional,
        returns,
        invoke,
        signature: Signature::user_defined(Volatility::Immutable),
    }))
}

impl ScalarUDFImpl for Function {
    fn name(&self) -> &str {
        self.name
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        if !(self.required..=self.args.len()).contains(&arg_types.len()) {
            return plan_err!(
                "[WRONG_NUM_ARGS.WITHOUT_SUGGESTION] The `{}` requires {} to {} parameters but the \
                 actual number is {}. SQLSTATE: 42605",
                self.name,
                self.required,
                self.args.len(),
                arg_types.len()
            );
        }
        let args = self.args.iter().zip(arg_types);
        args.map(|(a, t)| a.coerce(self.name, t)).collect()
    }

    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType> {
        (self.returns)(arg_types)
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let is_scalar = |a: &ColumnarValue| matches!(a, ColumnarValue::Scalar(_));
        let scalar = !args.args.is_empty() && args.args.iter().all(is_scalar);
        let rows = if scalar { 1 } else { args.number_rows };
        let execution = &args.config_options.execution;
        let arrays = args.args.iter().map(|a| a.to_array(rows));
        let out = (self.invoke)(&Call {
            args: arrays.collect::<Result<_>>()?,
            rows,
            return_type: args.return_field.data_type(),
            ansi: execution.enable_ansi_mode,
            zone: execution.time_zone.as_ref().map(|z| z.as_str()),
        })?;
        Ok(if scalar {
            ColumnarValue::Scalar(ScalarValue::try_from_array(&out, 0)?)
        } else {
            ColumnarValue::Array(out)
        })
    }
}
