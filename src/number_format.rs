// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Spark's `to_number(string, format)` and `try_to_number(string, format)`, which parse a number
//! with a format such as `'$99,999.99S'`, as Spark's `ToNumberParser` does. The type of the result
//! is a decimal with as many digits as the format has.

use std::sync::Arc;

use datafusion::arrow::array::{Array, ArrayRef, AsArray, Decimal128Array};
use datafusion::arrow::datatypes::{DataType, Field, FieldRef};
use datafusion::common::{exec_err, plan_err, Result, ScalarValue};
use datafusion::logical_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature,
    Volatility,
};

pub fn number_format_functions() -> Vec<Arc<ScalarUDF>> {
    [false, true]
        .into_iter()
        .map(|tolerant| {
            Arc::new(ScalarUDF::new_from_impl(ToNumber {
                tolerant,
                signature: Signature::user_defined(Volatility::Immutable),
            }))
        })
        .collect()
}

#[derive(Debug, Clone, Copy, PartialEq)]
enum Digits {
    /// A sequence that starts with 0, before the decimal point.
    Exactly(usize),
    AtMost(usize),
}

impl Digits {
    fn count(self) -> usize {
        match self {
            Digits::Exactly(n) | Digits::AtMost(n) => n,
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
enum Token {
    Digits(Digits),
    DecimalPoint,
    ThousandsSeparator,
    /// Digits and separators, in reverse order, and the digits alone.
    DigitGroups(Vec<Token>, Vec<Digits>),
    DollarSign,
    OptionalPlusOrMinusSign,
    OptionalMinusSign,
    OpeningAngleBracket,
    ClosingAngleBracket,
    Invalid,
}

impl Token {
    fn name(&self) -> &'static str {
        match self {
            Token::Digits(_) | Token::DigitGroups(..) => "digit sequence",
            Token::DecimalPoint => ". or D",
            Token::ThousandsSeparator => ", or G",
            Token::DollarSign => "$",
            Token::OptionalPlusOrMinusSign => "S",
            Token::OptionalMinusSign => "MI",
            Token::OpeningAngleBracket | Token::ClosingAngleBracket => "PR",
            Token::Invalid => "character",
        }
    }

    fn is_groups(&self) -> bool {
        matches!(self, Token::DigitGroups(..))
    }
}

/// A number format, in upper case.
struct Format {
    text: String,
    tokens: Vec<Token>,
    precision: usize,
    scale: usize,
}

fn invalid<T>(sub_class: &str, format: &str, message: &str) -> Result<T> {
    plan_err!(
        "[INVALID_FORMAT.{sub_class}] The format is invalid: '{format}'. {message} SQLSTATE: 42601"
    )
}

impl Format {
    fn new(format: &str) -> Result<Self> {
        let text = format.to_uppercase();
        let tokens = group(tokenize(&text));
        let digits = |tokens: &[Token]| -> usize {
            let counts = tokens.iter().map(|t| match t {
                Token::DigitGroups(_, digits) => digits.iter().map(|d| d.count()).sum(),
                _ => 0,
            });
            counts.sum()
        };
        let point = tokens.iter().position(|t| *t == Token::DecimalPoint);
        let format = Self {
            precision: digits(&tokens),
            scale: point.map_or(0, |p| digits(&tokens[p..])),
            text,
            tokens,
        };
        format.check(format.text.as_str())?;
        if format.precision > 38 {
            return exec_err!(
                "[DECIMAL_PRECISION_EXCEEDS_MAX_PRECISION] Decimal precision {} exceeds max \
                 precision 38. SQLSTATE: 22003",
                format.precision
            );
        }
        Ok(format)
    }

    fn data_type(&self) -> DataType {
        DataType::Decimal128(self.precision as u8, self.scale as i8)
    }

    /// Spark's `checkInputDataTypes`.
    fn check(&self, text: &str) -> Result<()> {
        let tokens = &self.tokens;
        if text.is_empty() {
            return plan_err!(
                "[INVALID_FORMAT.EMPTY] The format is invalid: ''. The number format string \
                 cannot be empty. SQLSTATE: 42601"
            );
        }
        let position = |t: &Token| tokens.iter().position(|x| x == t);
        let first_dollar = position(&Token::DollarSign);
        let first_digit = tokens.iter().position(Token::is_groups);
        let first_point = position(&Token::DecimalPoint);
        let Some(first_digit) = first_digit else {
            return invalid(
                "WRONG_NUM_DIGIT",
                text,
                "The format string requires at least one number digit.",
            );
        };
        if first_dollar.is_some_and(|dollar| first_digit < dollar) {
            return invalid(
                "CUR_MUST_BEFORE_DIGIT",
                text,
                "Currency characters must appear before digits in the number format.",
            );
        }
        if let (Some(point), Some(dollar)) = (first_point, first_dollar) {
            if point < dollar {
                return invalid(
                    "CUR_MUST_BEFORE_DEC",
                    text,
                    "Currency characters must appear before any decimal point in the number \
                     format.",
                );
            }
        }
        let groups = tokens.iter().enumerate().filter_map(|(i, t)| match t {
            Token::DigitGroups(tokens, digits) => Some((i, tokens, digits)),
            _ => None,
        });
        for (i, group, digits) in groups {
            let before = first_point.is_none_or(|p| i < p);
            let separator = |j: usize| group[j] == Token::ThousandsSeparator;
            let bad = (0..group.len()).any(|j| {
                separator(j)
                    && (j == 0 || j == group.len() - 1 || separator(j - 1) || separator(j + 1))
            });
            if before && bad {
                return invalid(
                    "CONT_THOUSANDS_SEPS",
                    text,
                    "Thousands separators (, or G) must have digits in between them in the \
                     number format.",
                );
            }
            if !before && group.len() > digits.len() {
                return invalid(
                    "THOUSANDS_SEPS_MUST_BEFORE_DEC",
                    text,
                    "Thousands separators (, or G) may not appear after the decimal point in the \
                     number format.",
                );
            }
        }
        for token in [
            Token::DecimalPoint,
            Token::OptionalPlusOrMinusSign,
            Token::OptionalMinusSign,
            Token::DollarSign,
            Token::ClosingAngleBracket,
        ] {
            if tokens.iter().filter(|t| **t == token).count() > 1 {
                let message = format!(
                    "At most one {} is allowed in the number format.",
                    token.name()
                );
                return invalid("WRONG_NUM_TOKEN", text, &message);
            }
        }
        use Token::*;
        let groups = DigitGroups(vec![], vec![]);
        let allowed: [&[Token]; 8] = [
            &[OpeningAngleBracket],
            &[OptionalMinusSign, OptionalPlusOrMinusSign],
            &[DollarSign],
            std::slice::from_ref(&groups),
            &[DecimalPoint],
            std::slice::from_ref(&groups),
            &[DollarSign],
            &[
                OptionalMinusSign,
                OptionalPlusOrMinusSign,
                ClosingAngleBracket,
            ],
        ];
        let mut index = 0;
        for allowed in allowed {
            let matches = |a: &Token| match a {
                DigitGroups(..) => tokens[index].is_groups(),
                a => *a == tokens[index],
            };
            if index < tokens.len() && allowed.iter().any(matches) {
                index += 1;
            }
        }
        if let Some(token) = tokens.get(index) {
            return invalid(
                "UNEXPECTED_TOKEN",
                text,
                &format!(
                    "Found the unexpected {} in the format string; the structure of the format \
                     string must match: `[MI|S]` `[$]` `[0|9|G|,]*` `[.|D]` `[0|9]*` `[$]` \
                     `[PR|MI|S]`.",
                    token.name()
                ),
            );
        }
        Ok(())
    }

    /// The unscaled value of `input`, or `None` if it does not match.
    fn parse(&self, input: &str) -> Option<i128> {
        let input: Vec<char> = input.chars().collect();
        let mut parser = Parser::default();
        let (mut opened, mut closed, mut negate, mut at) = (false, false, false, 0);
        for token in &self.tokens {
            let char = input.get(at).copied();
            match (token, char) {
                (Token::DigitGroups(_, digits), _) => {
                    at = parser.digit_groups(digits, &input, at)?
                }
                (Token::DecimalPoint, Some('.')) => {
                    parser.reached_point = true;
                    at += 1;
                }
                (Token::DollarSign, Some('$')) => at += 1,
                (Token::DollarSign, Some(_)) => return None,
                (Token::OptionalPlusOrMinusSign, Some('+')) => at += 1,
                (Token::OptionalPlusOrMinusSign | Token::OptionalMinusSign, Some('-')) => {
                    negate = !negate;
                    at += 1;
                }
                (Token::OpeningAngleBracket, Some('<')) => {
                    if opened {
                        return None;
                    }
                    opened = true;
                    at += 1;
                }
                (Token::ClosingAngleBracket, Some('>')) => {
                    if !opened {
                        return None;
                    }
                    closed = true;
                    negate = !negate;
                    at += 1;
                }
                _ => {}
            }
        }
        if at < input.len() || opened != closed {
            return None;
        }
        if parser.before.is_empty() && parser.after.is_empty() {
            return None;
        }
        let mut digits = parser.before;
        digits.push_str(&parser.after);
        digits.extend(std::iter::repeat_n(
            '0',
            self.scale.checked_sub(parser.after.len())?,
        ));
        let value = digits.parse::<i128>().ok()?;
        Some(if negate { -value } else { value })
    }
}

#[derive(Default)]
struct Parser {
    before: String,
    after: String,
    reached_point: bool,
    /// The sizes of the groups of digits found, from the last.
    sizes: Vec<usize>,
    in_group: usize,
}

impl Parser {
    fn digit_groups(&mut self, expected: &[Digits], input: &[char], start: usize) -> Option<usize> {
        self.in_group = 0;
        self.sizes.clear();
        let mut at = start;
        while at < input.len() && self.digit_or_comma(input[at]) {
            at += 1;
        }
        if at == input.len() {
            self.sizes.insert(0, self.in_group);
        }
        if self.sizes.len() > expected.len() {
            return None;
        }
        for (i, expected) in expected.iter().enumerate() {
            let found = self.sizes.get(i).copied().unwrap_or(0);
            match *expected {
                Digits::Exactly(n) if found != n => return None,
                Digits::AtMost(n) if found > n => return None,
                _ => {}
            }
        }
        Some(at)
    }

    fn digit_or_comma(&mut self, char: char) -> bool {
        match char {
            c if c.is_whitespace() => true,
            c if c.is_ascii_digit() => {
                self.in_group += 1;
                match self.reached_point {
                    true => self.after.push(c),
                    false => self.before.push(c),
                }
                true
            }
            ',' => {
                self.sizes.insert(0, self.in_group);
                self.in_group = 0;
                true
            }
            _ => {
                self.sizes.insert(0, self.in_group);
                false
            }
        }
    }
}

fn tokenize(format: &str) -> Vec<Token> {
    let chars: Vec<char> = format.chars().collect();
    let mut tokens = vec![];
    let (mut i, mut reached_point) = (0, false);
    while i < chars.len() {
        match chars[i] {
            c @ ('0' | '9') => {
                let start = i;
                i += 1;
                while i < chars.len() && matches!(chars[i], '0' | '9') {
                    i += 1;
                }
                let n = i - start;
                tokens.push(Token::Digits(match c == '0' && !reached_point {
                    true => Digits::Exactly(n),
                    false => Digits::AtMost(n),
                }));
                continue;
            }
            '.' | 'D' => {
                tokens.push(Token::DecimalPoint);
                reached_point = true;
            }
            ',' | 'G' => tokens.push(Token::ThousandsSeparator),
            '$' => tokens.push(Token::DollarSign),
            'S' => tokens.push(Token::OptionalPlusOrMinusSign),
            'M' if chars.get(i + 1) == Some(&'I') => {
                tokens.push(Token::OptionalMinusSign);
                i += 1;
            }
            'P' if chars.get(i + 1) == Some(&'R') => {
                tokens.insert(0, Token::OpeningAngleBracket);
                tokens.push(Token::ClosingAngleBracket);
                i += 1;
            }
            _ => tokens.push(Token::Invalid),
        }
        i += 1;
    }
    tokens
}

/// Puts digits and the separators between them together.
fn group(tokens: Vec<Token>) -> Vec<Token> {
    let mut grouped = vec![];
    let (mut group, mut digits) = (vec![], vec![]);
    let close = |grouped: &mut Vec<Token>, group: &mut Vec<Token>, digits: &mut Vec<Digits>| {
        if !group.is_empty() {
            group.reverse();
            digits.reverse();
            grouped.push(Token::DigitGroups(
                std::mem::take(group),
                std::mem::take(digits),
            ));
        }
    };
    for token in tokens {
        match token {
            Token::Digits(d) => {
                group.push(token);
                digits.push(d);
            }
            Token::ThousandsSeparator => group.push(token),
            other => {
                close(&mut grouped, &mut group, &mut digits);
                grouped.push(other);
            }
        }
    }
    close(&mut grouped, &mut group, &mut digits);
    grouped
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct ToNumber {
    tolerant: bool,
    signature: Signature,
}

impl ToNumber {
    /// The format, or `None` if it is NULL.
    fn format(&self, format: Option<&ScalarValue>) -> Result<Option<Format>> {
        match format {
            Some(f) if f.is_null() => Ok(None),
            Some(ScalarValue::Utf8(Some(f))) => Ok(Some(Format::new(f)?)),
            _ => plan_err!(
                "[DATATYPE_MISMATCH.NON_FOLDABLE_INPUT] Cannot resolve `{}` due to data type \
                 mismatch: the format must be a constant. SQLSTATE: 42K09",
                self.name()
            ),
        }
    }
}

impl ScalarUDFImpl for ToNumber {
    fn name(&self) -> &str {
        match self.tolerant {
            true => "try_to_number",
            false => "to_number",
        }
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        if arg_types.len() != 2 {
            return plan_err!(
                "[WRONG_NUM_ARGS.WITHOUT_SUGGESTION] The `{}` requires 2 parameters but the \
                 actual number is {}. SQLSTATE: 42605",
                self.name(),
                arg_types.len()
            );
        }
        Ok(vec![DataType::Utf8; 2])
    }

    fn return_type(&self, _: &[DataType]) -> Result<DataType> {
        plan_err!("return_field_from_args is used instead")
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        let format = self.format(args.scalar_arguments[1])?;
        let data_type = format.map_or(DataType::Decimal128(10, 0), |f| f.data_type());
        Ok(Arc::new(Field::new(self.name(), data_type, true)))
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let format = match &args.args[1] {
            ColumnarValue::Scalar(format) => self.format(Some(format))?,
            ColumnarValue::Array(_) => self.format(None)?,
        };
        let data_type = args.return_field.data_type().clone();
        let strings = args.args[0].to_array(args.number_rows)?;
        let strings = strings.as_string::<i32>();
        let Some(format) = format else {
            let nulls = Decimal128Array::new_null(strings.len()).with_data_type(data_type);
            return Ok(ColumnarValue::Array(Arc::new(nulls)));
        };
        let values = strings.iter().map(|s| match s {
            None => Ok(None),
            Some(s) => match (format.parse(s), self.tolerant) {
                (Some(value), _) => Ok(Some(value)),
                (None, true) => Ok(None),
                (None, false) => exec_err!(
                    "[INVALID_FORMAT.MISMATCH_INPUT] The format is invalid: {}. The input \
                     \"STRING\" {s} does not match the format. SQLSTATE: 42601",
                    format.text
                ),
            },
        });
        let values = values.collect::<Result<Decimal128Array>>()?;
        let values: ArrayRef = Arc::new(values.with_data_type(data_type));
        let scalar = args
            .args
            .iter()
            .all(|a| matches!(a, ColumnarValue::Scalar(_)));
        Ok(match scalar {
            true => ColumnarValue::Scalar(ScalarValue::try_from_array(&values, 0)?),
            false => ColumnarValue::Array(values),
        })
    }
}
