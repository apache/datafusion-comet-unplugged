// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Spark's functions of regular expressions, which are those of Java.
//!
//! `fancy-regex` has the lookaround and the backreferences of Java, which `regex` does not.
//! [`to_rust`] rewrites what Java writes otherwise.

use std::sync::Arc;

use datafusion::arrow::array::{
    ArrayRef, AsArray, BooleanBuilder, Int32Builder, ListBuilder, StringBuilder,
};
use datafusion::arrow::datatypes::{DataType, Field, Int32Type};
use datafusion::common::{exec_err, DataFusionError, Result};
use datafusion::logical_expr::ScalarUDF;
use fancy_regex::{Captures, Regex};

use crate::udf::Arg::{Int, Text};
use crate::udf::{function, Call};

pub fn regex_functions() -> Vec<Arc<ScalarUDF>> {
    let text = |_: &[DataType]| Ok(DataType::Utf8);
    let int = |_: &[DataType]| Ok(DataType::Int32);
    let boolean = |_: &[DataType]| Ok(DataType::Boolean);
    let texts = |_: &[DataType]| Ok(text_list());
    vec![
        function("rlike", &[Text, Text], 0, boolean, rlike),
        function("regexp", &[Text, Text], 0, boolean, rlike),
        function("regexp_like", &[Text, Text], 0, boolean, rlike),
        function("regexp_count", &[Text, Text], 0, int, count),
        function("regexp_instr", &[Text, Text, Int], 1, int, instr),
        function("regexp_substr", &[Text, Text], 0, text, substr),
        function("regexp_extract", &[Text, Text, Int], 1, text, extract),
        function(
            "regexp_extract_all",
            &[Text, Text, Int],
            1,
            texts,
            extract_all,
        ),
        function("regexp_replace", &[Text, Text, Text, Int], 1, text, replace),
        function("split", &[Text, Text, Int], 1, texts, split),
    ]
}

fn text_list() -> DataType {
    DataType::List(Arc::new(Field::new_list_field(DataType::Utf8, true)))
}

/// The pattern of `regex` that matches what `pattern` does in Java.
fn to_rust(pattern: &str) -> String {
    let mut out = String::with_capacity(pattern.len());
    let mut rest = pattern;
    while let Some(c) = rest.chars().next() {
        rest = &rest[c.len_utf8()..];
        if c != '\\' {
            out.push(c);
            continue;
        }
        let Some(escaped) = rest.chars().next() else {
            out.push('\\');
            break;
        };
        rest = &rest[escaped.len_utf8()..];
        match escaped {
            // These are of ASCII in Java, and of Unicode in Rust.
            'd' => out.push_str("[0-9]"),
            'D' => out.push_str("[^0-9]"),
            'w' => out.push_str("[a-zA-Z0-9_]"),
            'W' => out.push_str("[^a-zA-Z0-9_]"),
            's' => out.push_str(r"[ \t\n\x0B\f\r]"),
            'S' => out.push_str(r"[^ \t\n\x0B\f\r]"),
            'h' => {
                out.push_str(r"[ \t\xA0\u{1680}\u{180e}\u{2000}-\u{200a}\u{202f}\u{205f}\u{3000}]")
            }
            'Z' => out.push_str(r"(?=\n?\z)"),
            'Q' => {
                let (quoted, after) = rest.split_once(r"\E").unwrap_or((rest, ""));
                out.push_str(&fancy_regex::escape(quoted));
                rest = after;
            }
            'p' | 'P' if rest.starts_with('{') => {
                let end = rest.find('}').map_or(rest.len(), |i| i + 1);
                let (name, after) = rest.split_at(end);
                let class = match name {
                    "{Alpha}" => "alpha",
                    "{Digit}" => "digit",
                    "{Alnum}" => "alnum",
                    "{Upper}" => "upper",
                    "{Lower}" => "lower",
                    "{Punct}" => "punct",
                    "{Space}" => "space",
                    "{Blank}" => "blank",
                    "{Cntrl}" => "cntrl",
                    "{XDigit}" => "xdigit",
                    "{Graph}" => "graph",
                    "{Print}" => "print",
                    _ => "",
                };
                if class.is_empty() {
                    out.push('\\');
                    out.push(escaped);
                    // `\p{IsAlphabetic}` and `\p{InGreek}` are `\p{Alphabetic}` and `\p{Greek}`.
                    let plain = name
                        .strip_prefix("{Is")
                        .or_else(|| name.strip_prefix("{In"));
                    match plain {
                        Some(plain) => {
                            out.push('{');
                            out.push_str(plain);
                        }
                        None => out.push_str(name),
                    }
                } else {
                    let not = if escaped == 'P' { "^" } else { "" };
                    out.push_str(&format!("[[:{not}{class}:]]"));
                }
                rest = after;
            }
            c => {
                out.push('\\');
                out.push(c);
            }
        }
    }
    out
}

/// The regular expression of the last row, as most of the time all the rows have the same one.
#[derive(Default)]
struct Compiled(Option<(String, Regex)>);

impl Compiled {
    fn get(&mut self, name: &str, pattern: &str) -> Result<&Regex> {
        if self.0.as_ref().is_none_or(|(p, _)| p != pattern) {
            match Regex::new(&to_rust(pattern)) {
                Ok(regex) => self.0 = Some((pattern.to_string(), regex)),
                Err(e) => {
                    return exec_err!(
                        "[INVALID_PARAMETER_VALUE.PATTERN] The value of parameter(s) `regexp` in \
                         `{name}` is invalid: '{pattern}': {e}. SQLSTATE: 22023"
                    )
                }
            }
        }
        Ok(&self.0.as_ref().expect("just compiled").1)
    }
}

fn failed(e: fancy_regex::Error) -> DataFusionError {
    DataFusionError::Execution(format!("the regular expression failed: {e}"))
}

/// Calls `f` with each match, until it returns false. A match may be empty right after another one,
/// as in Java and not in Rust.
fn each_match(
    regex: &Regex,
    text: &str,
    mut f: impl FnMut(&Captures<str>) -> Result<bool>,
) -> Result<()> {
    let mut from = 0;
    while let Some(captures) = regex.captures_from_pos(text, from).map_err(failed)? {
        let all = captures.get(0).expect("a match has group 0");
        let (start, end) = (all.start(), all.end());
        if !f(&captures)? {
            break;
        }
        from = end;
        if start == end {
            match text[end..].chars().next() {
                Some(c) => from += c.len_utf8(),
                None => break,
            }
        }
    }
    Ok(())
}

/// Calls `f` with the text and the regular expression of each row, or `null` where an argument is
/// NULL.
fn each_row<B>(
    call: &Call,
    name: &str,
    out: &mut B,
    null: fn(&mut B),
    mut f: impl FnMut(&mut B, usize, &str, &Regex) -> Result<()>,
) -> Result<()> {
    let texts = call.args[0].as_string::<i32>();
    let patterns = call.args[1].as_string::<i32>();
    let mut compiled = Compiled::default();
    for row in 0..call.rows {
        if call.any_null(row) {
            null(out);
        } else {
            let regex = compiled.get(name, patterns.value(row))?;
            f(out, row, texts.value(row), regex)?;
        }
    }
    Ok(())
}

fn rlike(call: &Call) -> Result<ArrayRef> {
    let mut out = BooleanBuilder::new();
    each_row(
        call,
        "rlike",
        &mut out,
        |o| o.append_null(),
        |out, _, text, regex| {
            out.append_value(regex.is_match(text).map_err(failed)?);
            Ok(())
        },
    )?;
    Ok(Arc::new(out.finish()))
}

fn count(call: &Call) -> Result<ArrayRef> {
    let mut out = Int32Builder::new();
    each_row(
        call,
        "regexp_count",
        &mut out,
        |o| o.append_null(),
        |out, _, text, regex| {
            let mut n = 0;
            each_match(regex, text, |_| {
                n += 1;
                Ok(true)
            })?;
            out.append_value(n);
            Ok(())
        },
    )?;
    Ok(Arc::new(out.finish()))
}

/// The position of the first match in characters, from 1, or 0. Spark ignores the third argument,
/// except where it is NULL.
fn instr(call: &Call) -> Result<ArrayRef> {
    let mut out = Int32Builder::new();
    each_row(
        call,
        "regexp_instr",
        &mut out,
        |o| o.append_null(),
        |out, _, text, regex| {
            let found = regex.find(text).map_err(failed)?;
            out.append_value(found.map_or(0, |m| text[..m.start()].chars().count() as i32 + 1));
            Ok(())
        },
    )?;
    Ok(Arc::new(out.finish()))
}

fn substr(call: &Call) -> Result<ArrayRef> {
    let mut out = StringBuilder::new();
    each_row(
        call,
        "regexp_substr",
        &mut out,
        |o| o.append_null(),
        |out, _, text, regex| {
            out.append_option(regex.find(text).map_err(failed)?.map(|m| m.as_str()));
            Ok(())
        },
    )?;
    Ok(Arc::new(out.finish()))
}

/// The group to extract, 1 if the call has none.
fn group(call: &Call, name: &str, row: usize, regex: &Regex) -> Result<usize> {
    let group = call
        .args
        .get(2)
        .map_or(1, |g| g.as_primitive::<Int32Type>().value(row));
    let groups = regex.captures_len() - 1;
    match usize::try_from(group) {
        Ok(g) if g <= groups => Ok(g),
        _ => exec_err!(
            "[INVALID_PARAMETER_VALUE.REGEX_GROUP_INDEX] The value of parameter(s) `idx` in \
             `{name}` is invalid: Expects group index between 0 and {groups}, but got {group}. \
             SQLSTATE: 22023"
        ),
    }
}

fn extract(call: &Call) -> Result<ArrayRef> {
    let mut out = StringBuilder::new();
    let name = "regexp_extract";
    each_row(
        call,
        name,
        &mut out,
        |o| o.append_null(),
        |out, row, text, regex| {
            let group = group(call, name, row, regex)?;
            let captures = regex.captures(text).map_err(failed)?;
            out.append_value(
                captures
                    .and_then(|c| c.get(group))
                    .map_or("", |m| m.as_str()),
            );
            Ok(())
        },
    )?;
    Ok(Arc::new(out.finish()))
}

fn extract_all(call: &Call) -> Result<ArrayRef> {
    let mut out = ListBuilder::new(StringBuilder::new());
    let name = "regexp_extract_all";
    each_row(
        call,
        name,
        &mut out,
        |o| o.append_null(),
        |out, row, text, regex| {
            let group = group(call, name, row, regex)?;
            each_match(regex, text, |c| {
                out.values()
                    .append_value(c.get(group).map_or("", |m| m.as_str()));
                Ok(true)
            })?;
            out.append(true);
            Ok(())
        },
    )?;
    Ok(Arc::new(out.finish()))
}

/// Appends `replacement`, in which `$1` and `${name}` are groups, and `\` quotes a character.
fn append_replacement(
    replacement: &str,
    regex: &Regex,
    captures: &Captures<str>,
    out: &mut String,
) -> Result<()> {
    let mut chars = replacement.chars().peekable();
    while let Some(c) = chars.next() {
        match c {
            '\\' => match chars.next() {
                Some(c) => out.push(c),
                None => return exec_err!("character to be escaped is missing"),
            },
            '$' if chars.next_if_eq(&'{').is_some() => {
                let name: String = chars.by_ref().take_while(|c| *c != '}').collect();
                if !regex.capture_names().flatten().any(|n| n == name) {
                    return exec_err!("No group with name {{{name}}}");
                }
                out.push_str(captures.name(&name).map_or("", |m| m.as_str()));
            }
            '$' => {
                let Some(first) = chars.next().and_then(|c| c.to_digit(10)) else {
                    return exec_err!("Illegal group reference");
                };
                let mut group = first as usize;
                if group >= regex.captures_len() {
                    return exec_err!("No group {group}");
                }
                // More digits belong to the number for as long as there is such a group.
                while let Some(digit) = chars.peek().and_then(|c| c.to_digit(10)) {
                    let longer = group * 10 + digit as usize;
                    if longer >= regex.captures_len() {
                        break;
                    }
                    group = longer;
                    chars.next();
                }
                out.push_str(captures.get(group).map_or("", |m| m.as_str()));
            }
            c => out.push(c),
        }
    }
    Ok(())
}

fn replace(call: &Call) -> Result<ArrayRef> {
    let replacements = call.args[2].as_string::<i32>();
    let mut out = StringBuilder::new();
    let mut buffer = String::new();
    let name = "regexp_replace";
    each_row(
        call,
        name,
        &mut out,
        |o| o.append_null(),
        |out, row, text, regex| {
            let position = call
                .args
                .get(3)
                .map_or(1, |p| p.as_primitive::<Int32Type>().value(row));
            if position < 1 {
                return exec_err!(
                "[DATATYPE_MISMATCH.VALUE_OUT_OF_RANGE] The position of `{name}` must be in the \
                 range of (0, 2147483647], but it is {position}. SQLSTATE: 42K09"
            );
            }
            let start = text
                .char_indices()
                .nth(position as usize - 1)
                .map_or(text.len(), |(i, _)| i);
            let (before, text) = text.split_at(start);
            buffer.clear();
            buffer.push_str(before);
            let mut copied = 0;
            // Spark leaves the text as it is when the position is after its end.
            if position == 1 || !text.is_empty() {
                each_match(regex, text, |c| {
                    let all = c.get(0).expect("a match has group 0");
                    buffer.push_str(&text[copied..all.start()]);
                    copied = all.end();
                    append_replacement(replacements.value(row), regex, c, &mut buffer)?;
                    Ok(true)
                })?;
            }
            buffer.push_str(&text[copied..]);
            out.append_value(&buffer);
            Ok(())
        },
    )?;
    Ok(Arc::new(out.finish()))
}

fn split(call: &Call) -> Result<ArrayRef> {
    let patterns = call.args[1].as_string::<i32>();
    let mut out = ListBuilder::new(StringBuilder::new());
    each_row(
        call,
        "split",
        &mut out,
        |o| o.append_null(),
        |out, row, text, regex| {
            let limit = call
                .args
                .get(2)
                .map_or(-1, |l| l.as_primitive::<Int32Type>().value(row));
            let limit = usize::try_from(limit)
                .ok()
                .filter(|l| *l > 0)
                .unwrap_or(usize::MAX);
            let values = out.values();
            if patterns.value(row).is_empty() && !text.is_empty() {
                // One part for each character, without the empty one that Java has at the end.
                let mut chars = text.char_indices().peekable();
                let mut parts = 0;
                while let Some((start, _)) = chars.next() {
                    parts += 1;
                    if parts == limit {
                        values.append_value(&text[start..]);
                        break;
                    }
                    let end = chars.peek().map_or(text.len(), |(i, _)| *i);
                    values.append_value(&text[start..end]);
                }
                out.append(true);
                return Ok(());
            }
            let mut from = 0;
            let mut parts = 1;
            each_match(regex, text, |c| {
                let all = c.get(0).expect("a match has group 0");
                if parts == limit {
                    return Ok(false);
                }
                // An empty match at the start splits nothing off.
                if all.end() > 0 {
                    values.append_value(&text[from..all.start()]);
                    from = all.end();
                    parts += 1;
                }
                Ok(true)
            })?;
            values.append_value(&text[from..]);
            out.append(true);
            Ok(())
        },
    )?;
    Ok(Arc::new(out.finish()))
}
