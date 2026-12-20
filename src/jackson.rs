// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Reads and writes JSON as the Jackson library does, which Spark's JSON functions use.
//!
//! This began as the parser of `get_json_object` in `crates/functions`, which has only the features
//! that function needs and is to stay the same as that of datafusion-spark.

use std::borrow::Cow;
use std::fmt::Write;

use crate::cast::write_double;

/// Jackson's `StreamReadConstraints.DEFAULT_MAX_DEPTH`
const MAX_DEPTH: usize = 1000;
/// Jackson's `StreamReadConstraints.DEFAULT_MAX_NUM_LEN`
const MAX_NUMBER_DIGITS: usize = 1000;
/// Jackson's `StreamReadConstraints.DEFAULT_MAX_NAME_LEN`, in UTF-16 units
const MAX_NAME_LENGTH: usize = 50_000;

/// The JSON is malformed or exceeds one of Jackson's limits.
#[derive(Debug)]
pub struct Malformed;

/// What Jackson calls the features of its parser.
#[derive(Debug, Clone, Copy)]
pub struct Features {
    pub comments: bool,
    pub unquoted_names: bool,
    pub single_quotes: bool,
    pub leading_zeros: bool,
    /// `NaN`, `Infinity`, `+INF` and `-INF`.
    pub non_numeric_numbers: bool,
    pub any_escape: bool,
    /// Control characters in strings, without escapes.
    pub control_characters: bool,
}

impl Features {
    /// Those of Spark's `SharedFactory`.
    pub const SHARED: Self = Self {
        comments: false,
        unquoted_names: false,
        single_quotes: true,
        leading_zeros: false,
        non_numeric_numbers: false,
        any_escape: false,
        control_characters: true,
    };
}

type Result<T> = std::result::Result<T, Malformed>;

#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Token<'a> {
    StartObject,
    EndObject,
    StartArray,
    EndArray,
    Field(Text<'a>),
    String(Text<'a>),
    Integer(&'a str),
    Float(&'a str),
    /// `NaN` or an infinity.
    NonNumeric(&'a str),
    True,
    False,
    Null,
}

/// The contents of a string, with its escapes as they were written. The escapes are valid.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Text<'a> {
    raw: &'a str,
    has_escapes: bool,
}

impl<'a> Text<'a> {
    /// The string's UTF-16 units. An escape can be half of a surrogate pair.
    fn units(&self) -> impl Iterator<Item = u16> + 'a {
        let mut units = self.raw.encode_utf16();
        std::iter::from_fn(move || {
            let unit = units.next()?;
            if unit != u16::from(b'\\') {
                return Some(unit);
            }
            let escape = units.next()?;
            Some(match u8::try_from(escape).unwrap_or_default() {
                b'b' => 0x08,
                b'f' => 0x0c,
                b'n' => 0x0a,
                b'r' => 0x0d,
                b't' => 0x09,
                b'u' => (0..4).try_fold(0, |unit, _| {
                    let digit = char::from(u8::try_from(units.next()?).ok()?).to_digit(16)?;
                    Some(unit << 4 | digit as u16)
                })?,
                _ => escape,
            })
        })
    }

    /// The string, with a question mark for half of a surrogate pair, as Java encodes it.
    pub fn decode(&self) -> Cow<'a, str> {
        if !self.has_escapes {
            return Cow::Borrowed(self.raw);
        }
        let chars = char::decode_utf16(self.units()).map(|c| c.unwrap_or('?'));
        Cow::Owned(chars.collect())
    }

    /// Whether this is the string `other`.
    pub fn is(&self, other: &str) -> bool {
        if self.has_escapes {
            self.units().eq(other.encode_utf16())
        } else {
            self.raw == other
        }
    }
}

/// A streaming parser, as Jackson's `JsonParser`. It reads no further than it is asked to, so
/// nothing after the outermost value is looked at.
pub struct Parser<'a> {
    features: Features,
    rest: &'a str,
    token: Option<Token<'a>>,
    /// The objects and arrays that the parser is in, by the character that ends them.
    open: Vec<char>,
    /// Whether the next value or field is the first of its object or array.
    first: bool,
}

impl<'a> Parser<'a> {
    pub fn new(json: &'a str) -> Self {
        Self::with_features(json, Features::SHARED)
    }

    pub fn with_features(json: &'a str, features: Features) -> Self {
        Self {
            features,
            rest: json,
            token: None,
            open: vec![],
            first: true,
        }
    }

    /// The token that [`Self::next`] returned last.
    pub fn token(&self) -> Option<Token<'a>> {
        self.token
    }

    /// Moves to the next token. The end of the input is an error.
    pub fn next(&mut self) -> Result<Token<'a>> {
        let token = self.read()?;
        self.token = Some(token);
        Ok(token)
    }

    /// Whether there is nothing but whitespace left.
    pub fn at_end(&mut self) -> bool {
        self.skip_whitespace();
        self.rest.is_empty()
    }

    /// How many objects and arrays the parser is in.
    pub fn depth(&self) -> usize {
        self.open.len()
    }

    /// Moves to the end of the object or array that starts at the current token, if one does.
    pub fn skip_children(&mut self) -> Result<()> {
        if matches!(self.token, Some(Token::StartObject | Token::StartArray)) {
            let depth = self.open.len();
            while self.open.len() >= depth {
                self.next()?;
            }
        }
        Ok(())
    }

    fn skip_whitespace(&mut self) {
        loop {
            self.rest = self.rest.trim_start_matches([' ', '\t', '\n', '\r']);
            let end = match self.rest.as_bytes() {
                [b'/', b'/', ..] if self.features.comments => self.rest.find('\n'),
                [b'/', b'*', ..] if self.features.comments => {
                    self.rest[2..].find("*/").map(|end| end + 4)
                }
                _ => return,
            };
            self.rest = &self.rest[end.unwrap_or(self.rest.len())..];
        }
    }

    fn eat(&mut self, c: char) -> bool {
        match self.rest.strip_prefix(c) {
            Some(rest) => {
                self.rest = rest;
                true
            }
            None => false,
        }
    }

    fn expect(&mut self, c: char) -> Result<()> {
        self.eat(c).then_some(()).ok_or(Malformed)
    }

    fn read(&mut self) -> Result<Token<'a>> {
        self.skip_whitespace();
        if matches!(self.token, Some(Token::Field(_))) {
            return self.value();
        }
        let Some(&end) = self.open.last() else {
            return self.value();
        };
        if self.eat(end) {
            self.open.pop();
            self.first = false;
            return Ok(if end == '}' {
                Token::EndObject
            } else {
                Token::EndArray
            });
        }
        if !self.first {
            self.expect(',')?;
            self.skip_whitespace();
        }
        self.first = false;
        if end == ']' {
            return self.value();
        }
        let name = match self.quote() {
            Some(quote) => self.string(quote)?,
            None if self.features.unquoted_names => self.unquoted_name()?,
            None => return Err(Malformed),
        };
        if name.raw.len() > MAX_NAME_LENGTH && name.units().nth(MAX_NAME_LENGTH).is_some() {
            return Err(Malformed);
        }
        self.skip_whitespace();
        self.expect(':')?;
        Ok(Token::Field(name))
    }

    fn value(&mut self) -> Result<Token<'a>> {
        if let Some(quote) = self.quote() {
            return Ok(Token::String(self.string(quote)?));
        }
        match self.rest.as_bytes().first() {
            Some(b'{') => self.start('}', Token::StartObject),
            Some(b'[') => self.start(']', Token::StartArray),
            Some(b't') => self.literal("true", Token::True),
            Some(b'f') => self.literal("false", Token::False),
            Some(b'n') => self.literal("null", Token::Null),
            Some(b'-' | b'+' | b'N' | b'I')
                if self.features.non_numeric_numbers && self.non_numeric().is_some() =>
            {
                let text = self.non_numeric().ok_or(Malformed)?;
                self.literal(text, Token::NonNumeric(text))
            }
            Some(b'-' | b'0'..=b'9') => self.number(),
            _ => Err(Malformed),
        }
    }

    fn non_numeric(&self) -> Option<&'static str> {
        // In an order in which none is the start of one that follows.
        const NAMES: [&str; 6] = ["NaN", "Infinity", "-Infinity", "+Infinity", "-INF", "+INF"];
        NAMES.into_iter().find(|name| self.rest.starts_with(name))
    }

    fn unquoted_name(&mut self) -> Result<Text<'a>> {
        let is_part = |c: char| c.is_alphanumeric() || "_$@#*+-".contains(c);
        let end = self.rest.find(|c| !is_part(c)).unwrap_or(self.rest.len());
        let (raw, rest) = self.rest.split_at(end);
        if raw.is_empty() {
            return Err(Malformed);
        }
        self.rest = rest;
        Ok(Text {
            raw,
            has_escapes: false,
        })
    }

    fn start(&mut self, end: char, token: Token<'a>) -> Result<Token<'a>> {
        if self.open.len() == MAX_DEPTH {
            return Err(Malformed);
        }
        self.rest = &self.rest[1..];
        self.open.push(end);
        self.first = true;
        Ok(token)
    }

    fn literal(&mut self, text: &str, token: Token<'a>) -> Result<Token<'a>> {
        self.rest = self.rest.strip_prefix(text).ok_or(Malformed)?;
        match self.rest.chars().next() {
            Some(c) if c.is_alphanumeric() || c == '_' => Err(Malformed),
            _ => Ok(token),
        }
    }

    fn number(&mut self) -> Result<Token<'a>> {
        let mut start = self.rest;
        self.eat('-');
        while self.features.leading_zeros
            && self.rest.starts_with('0')
            && self.rest[1..].starts_with(|c: char| c.is_ascii_digit())
        {
            self.rest = &self.rest[1..];
            // The zeros are not part of the number, but there is no text without those after a sign.
            if !start.starts_with('-') {
                start = self.rest;
            }
        }
        let starts_with_zero = self.eat('0');
        let mut digits = if starts_with_zero { 1 } else { self.digits()? };
        let has_fraction = self.eat('.');
        if has_fraction {
            digits += self.digits()?;
        }
        let has_exponent = self.eat('e') || self.eat('E');
        if has_exponent {
            if !self.eat('-') {
                self.eat('+');
            }
            digits += self.digits()?;
        }
        // Inside an object or array, whatever follows is checked with the next token.
        let at_end = self.rest.is_empty() || self.rest.starts_with([' ', '\t', '\n', '\r']);
        // Jackson has a second way to read a number, for one that starts with 0 or reaches the end
        // of its input buffer. That counts one digit too few if the number has a fraction or an
        // exponent, but not both.
        let uncounted =
            usize::from((starts_with_zero || self.rest.is_empty()) && has_fraction != has_exponent);
        if digits - uncounted > MAX_NUMBER_DIGITS || (self.open.is_empty() && !at_end) {
            return Err(Malformed);
        }
        let text = &start[..start.len() - self.rest.len()];
        Ok(if has_fraction || has_exponent {
            Token::Float(text)
        } else {
            Token::Integer(text)
        })
    }

    /// Skips at least one digit, and returns how many there were.
    fn digits(&mut self) -> Result<usize> {
        let rest = self.rest.trim_start_matches(|c: char| c.is_ascii_digit());
        let count = self.rest.len() - rest.len();
        self.rest = rest;
        if count > 0 {
            Ok(count)
        } else {
            Err(Malformed)
        }
    }

    /// The quote that a string starts with here, if one does.
    fn quote(&self) -> Option<char> {
        let is_quote = |c: &char| *c == '"' || *c == '\'' && self.features.single_quotes;
        self.rest.chars().next().filter(is_quote)
    }

    fn string(&mut self, quote: char) -> Result<Text<'a>> {
        let text = &self.rest[1..];
        let bytes = text.as_bytes();
        let mut has_escapes = false;
        let mut i = 0;
        loop {
            i += bytes[i..]
                .iter()
                .position(|&b| b == quote as u8 || b == b'\\' || b < b' ')
                .ok_or(Malformed)?;
            if bytes[i] < b' ' {
                if !self.features.control_characters {
                    return Err(Malformed);
                }
                i += 1;
                continue;
            }
            if bytes[i] != b'\\' {
                self.rest = &text[i + 1..];
                return Ok(Text {
                    raw: &text[..i],
                    has_escapes,
                });
            }
            has_escapes = true;
            match bytes.get(i + 1) {
                Some(b'\'') if !self.features.single_quotes && !self.features.any_escape => {
                    return Err(Malformed);
                }
                Some(b'"' | b'\'' | b'\\' | b'/' | b'b' | b'f' | b'n' | b'r' | b't') => i += 2,
                Some(b'u')
                    if bytes
                        .get(i + 2..i + 6)
                        .is_some_and(|hex| hex.iter().all(u8::is_ascii_hexdigit)) =>
                {
                    i += 6
                }
                Some(&b) if b != b'u' && self.features.any_escape => {
                    i += 1 + text[i + 1..].chars().next().map_or(0, char::len_utf8);
                }
                _ => return Err(Malformed),
            }
        }
    }
}

/// Writes the value that the parser is at the start of, and moves the parser to the end of it. Jackson
/// does not keep the text of numbers that have a fraction or an exponent.
pub fn copy(parser: &mut Parser, out: &mut String) -> Result<()> {
    let mut depth = 0;
    let mut token = parser.token().ok_or(Malformed)?;
    // Whether a comma comes before the next value or name.
    let mut after_value = false;
    loop {
        let ends = matches!(token, Token::EndObject | Token::EndArray);
        if after_value && !ends {
            out.push(',');
        }
        after_value = true;
        match token {
            Token::StartObject | Token::StartArray => {
                let is_object = token == Token::StartObject;
                out.push(if is_object { '{' } else { '[' });
                after_value = false;
                depth += 1;
            }
            Token::EndObject | Token::EndArray => {
                let is_object = token == Token::EndObject;
                out.push(if is_object { '}' } else { ']' });
                depth -= 1;
            }
            Token::Field(name) => {
                write_text(&name, out);
                out.push(':');
                after_value = false;
            }
            Token::String(text) => write_text(&text, out),
            // Jackson reads it as an `int`, which has no negative zero.
            Token::Integer("-0") => out.push('0'),
            Token::Integer(text) => out.push_str(text),
            Token::Float(text) => {
                let value: f64 = text.parse().map_err(|_| Malformed)?;
                write_float(value, out);
            }
            Token::NonNumeric(text) => write_float(non_numeric(text).ok_or(Malformed)?, out),
            Token::True => out.push_str("true"),
            Token::False => out.push_str("false"),
            Token::Null => out.push_str("null"),
        }
        if depth == 0 {
            return Ok(());
        }
        token = parser.next()?;
    }
}

/// The value of `NaN` and the names of the infinities.
pub fn non_numeric(text: &str) -> Option<f64> {
    Some(match text {
        "NaN" => f64::NAN,
        "Infinity" | "+Infinity" | "+INF" => f64::INFINITY,
        "-Infinity" | "-INF" => f64::NEG_INFINITY,
        _ => return None,
    })
}

/// Writes a double, which is a string if it is not a number in JSON.
fn write_float(value: f64, out: &mut String) {
    let quote = if value.is_finite() { "" } else { "\"" };
    out.push_str(quote);
    write_double(value, &format!("{value:e}"), out).expect("writing to a String does not fail");
    out.push_str(quote);
}

/// Writes a string as Jackson does to a stream of bytes, where a character outside the Basic
/// Multilingual Plane is two escapes.
fn write_text(text: &Text, out: &mut String) {
    out.push('"');
    for c in char::decode_utf16(text.units()) {
        match c {
            Ok(c) if c > '\u{ffff}' => write_escapes(c, out),
            Ok(c) => write_char(c, out),
            Err(e) => write_escape(e.unpaired_surrogate(), out),
        }
    }
    out.push('"');
}

/// Writes a character of a string, with an escape if it needs one.
pub fn write_char(c: char, out: &mut String) {
    match c {
        '"' => out.push_str("\\\""),
        '\\' => out.push_str("\\\\"),
        '\u{8}' => out.push_str("\\b"),
        '\u{c}' => out.push_str("\\f"),
        '\n' => out.push_str("\\n"),
        '\r' => out.push_str("\\r"),
        '\t' => out.push_str("\\t"),
        c if c < ' ' => write_escape(c as u16, out),
        c => out.push(c),
    }
}

/// Writes a character as the escapes of its UTF-16 units.
pub fn write_escapes(c: char, out: &mut String) {
    for unit in c.encode_utf16(&mut [0; 2]) {
        write_escape(*unit, out);
    }
}

fn write_escape(unit: u16, out: &mut String) {
    write!(out, "\\u{unit:04X}").expect("writing to a String does not fail");
}
