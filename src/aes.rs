// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Spark's `aes_encrypt`, `aes_decrypt` and `try_aes_decrypt`, in the modes that Spark supports:
//! ECB and CBC with PKCS#7 padding, and GCM without padding. CBC and GCM put the initialization
//! vector, random unless it is given, before the encrypted bytes.

use std::sync::Arc;

use aes::cipher::block_padding::Pkcs7;
use aes::cipher::{BlockDecryptMut, BlockEncryptMut, KeyInit, KeyIvInit};
use aes::{Aes128, Aes192, Aes256};
use aes_gcm::aead::consts::U12;
use aes_gcm::aead::{Aead, Payload};
use aes_gcm::AesGcm;
use datafusion::arrow::array::{ArrayRef, AsArray, BinaryArray};
use datafusion::arrow::datatypes::DataType;
use datafusion::common::{exec_err, DataFusionError, Result};
use datafusion::logical_expr::ScalarUDF;

use crate::udf::Arg::{Binary, Text};
use crate::udf::{function, Call};

pub fn aes_functions() -> Vec<Arc<ScalarUDF>> {
    let binary = |_: &[DataType]| Ok(DataType::Binary);
    vec![
        function(
            "aes_encrypt",
            &[Binary, Binary, Text, Text, Binary, Binary],
            4,
            binary,
            |call| run(call, Direction::Encrypt),
        ),
        function(
            "aes_decrypt",
            &[Binary, Binary, Text, Text, Binary],
            3,
            binary,
            |call| run(call, Direction::Decrypt),
        ),
        function(
            "try_aes_decrypt",
            &[Binary, Binary, Text, Text, Binary],
            3,
            binary,
            |call| run(call, Direction::TryDecrypt),
        ),
    ]
}

#[derive(Clone, Copy, PartialEq)]
enum Direction {
    Encrypt,
    Decrypt,
    TryDecrypt,
}

#[derive(Clone, Copy)]
enum Mode {
    Ecb,
    Cbc,
    Gcm,
}

impl Mode {
    fn parse(mode: &str, padding: &str) -> Result<Self> {
        let padding_is = |p: &str| padding.eq_ignore_ascii_case(p);
        let pkcs = padding_is("PKCS") || padding_is("DEFAULT");
        match mode.to_ascii_uppercase().as_str() {
            "ECB" if pkcs => Ok(Mode::Ecb),
            "CBC" if pkcs => Ok(Mode::Cbc),
            "GCM" if padding_is("NONE") || padding_is("DEFAULT") => Ok(Mode::Gcm),
            _ => exec_err!(
                "[UNSUPPORTED_FEATURE.AES_MODE] The feature is not supported: AES-{mode} with the \
                 padding {padding} by the `aes_encrypt`/`aes_decrypt` function. SQLSTATE: 0A000"
            ),
        }
    }

    fn iv_length(self) -> usize {
        match self {
            Mode::Ecb => 0,
            Mode::Cbc => 16,
            Mode::Gcm => 12,
        }
    }

    fn name(self) -> &'static str {
        match self {
            Mode::Ecb => "ECB",
            Mode::Cbc => "CBC",
            Mode::Gcm => "GCM",
        }
    }
}

fn crypto_error<T>(detail: impl std::fmt::Display) -> Result<T> {
    exec_err!(
        "[INVALID_PARAMETER_VALUE.AES_CRYPTO_ERROR] The value of parameter(s) `expr`, `key` in \
         `aes_encrypt`/`aes_decrypt` is invalid: detail message: {detail} SQLSTATE: 22023"
    )
}

fn run(call: &Call, direction: Direction) -> Result<ArrayRef> {
    let binary = |i: usize| call.args.get(i).map(|a| a.as_binary::<i32>());
    let text = |i: usize| call.args.get(i).map(|a| a.as_string::<i32>());
    let (inputs, keys, modes, paddings) = (binary(0), binary(1), text(2), text(3));
    let (ivs, aads) = match direction {
        Direction::Encrypt => (binary(4), binary(5)),
        _ => (None, binary(4)),
    };
    let values = (0..call.rows).map(|row| {
        if call.any_null(row) {
            return Ok(None);
        }
        let mode = modes.map_or("GCM", |m| m.value(row));
        let padding = paddings.map_or("DEFAULT", |p| p.value(row));
        let iv = ivs.map_or(&[][..], |iv| iv.value(row));
        let aad = aads.map_or(&[][..], |aad| aad.value(row));
        let (input, key) = (inputs.unwrap().value(row), keys.unwrap().value(row));
        let result = match direction {
            Direction::Encrypt => encrypt(input, key, mode, padding, iv, aad),
            _ => decrypt(input, key, mode, padding, aad),
        };
        match (result, direction) {
            (Ok(value), _) => Ok(Some(value)),
            (Err(_), Direction::TryDecrypt) => Ok(None),
            (Err(e), _) => Err(e),
        }
    });
    let values = values.collect::<Result<Vec<_>>>()?;
    Ok(Arc::new(BinaryArray::from_iter(values)))
}

fn check_key(key: &[u8]) -> Result<()> {
    match key.len() {
        16 | 24 | 32 => Ok(()),
        n => exec_err!(
            "[INVALID_PARAMETER_VALUE.AES_KEY_LENGTH] The value of parameter(s) `key` in \
             `aes_encrypt`/`aes_decrypt` is invalid: expects a binary value with 16, 24 or 32 \
             bytes, but got {n} bytes. SQLSTATE: 22023"
        ),
    }
}

fn check_aad(mode: Mode, function: &str, aad: &[u8]) -> Result<()> {
    if !aad.is_empty() && !matches!(mode, Mode::Gcm) {
        return exec_err!(
            "[UNSUPPORTED_FEATURE.AES_MODE_AAD] The feature is not supported: `{function}` with \
             AES-{} does not support additional authenticate data (AAD). SQLSTATE: 0A000",
            mode.name()
        );
    }
    Ok(())
}

/// Runs `$body` with `$cipher` the AES of the length of `$key`.
macro_rules! with_cipher {
    ($key:expr, $cipher:ident => $body:expr) => {
        match $key.len() {
            16 => {
                type $cipher = Aes128;
                $body
            }
            24 => {
                type $cipher = Aes192;
                $body
            }
            _ => {
                type $cipher = Aes256;
                $body
            }
        }
    };
}

fn encrypt(
    input: &[u8],
    key: &[u8],
    mode: &str,
    padding: &str,
    iv: &[u8],
    aad: &[u8],
) -> Result<Vec<u8>> {
    check_key(key)?;
    let mode = Mode::parse(mode, padding)?;
    let iv = if iv.is_empty() {
        let mut iv = vec![0; mode.iv_length()];
        getrandom::fill(&mut iv).map_err(|e| DataFusionError::External(Box::new(e)))?;
        iv
    } else if matches!(mode, Mode::Ecb) {
        return exec_err!(
            "[UNSUPPORTED_FEATURE.AES_MODE_IV] The feature is not supported: `aes_encrypt` with \
             AES-ECB does not support initialization vectors (IVs). SQLSTATE: 0A000"
        );
    } else {
        iv.to_vec()
    };
    if iv.len() != mode.iv_length() {
        return exec_err!(
            "[INVALID_PARAMETER_VALUE.AES_IV_LENGTH] The value of parameter(s) `iv` in \
             `aes_encrypt`/`aes_decrypt` is invalid: supports 16-byte CBC IVs and 12-byte GCM \
             IVs, but got {} bytes for {}. SQLSTATE: 22023",
            iv.len(),
            mode.name()
        );
    }
    check_aad(mode, "aes_encrypt", aad)?;
    let encrypted = with_cipher!(key, C => match mode {
        Mode::Ecb => ecb::Encryptor::<C>::new(key.into()).encrypt_padded_vec_mut::<Pkcs7>(input),
        Mode::Cbc => cbc::Encryptor::<C>::new(key.into(), iv.as_slice().into())
            .encrypt_padded_vec_mut::<Pkcs7>(input),
        Mode::Gcm => {
            let cipher = AesGcm::<C, U12>::new(key.into());
            let payload = Payload { msg: input, aad };
            match cipher.encrypt(iv.as_slice().into(), payload) {
                Ok(encrypted) => encrypted,
                Err(e) => return crypto_error(e),
            }
        }
    });
    Ok([iv, encrypted].concat())
}

fn decrypt(input: &[u8], key: &[u8], mode: &str, padding: &str, aad: &[u8]) -> Result<Vec<u8>> {
    check_key(key)?;
    let mode = Mode::parse(mode, padding)?;
    check_aad(mode, "aes_decrypt", aad)?;
    let Some((iv, input)) = input.split_at_checked(mode.iv_length()) else {
        return crypto_error("Input too short");
    };
    let decrypted = with_cipher!(key, C => match mode {
        Mode::Ecb => ecb::Decryptor::<C>::new(key.into()).decrypt_padded_vec_mut::<Pkcs7>(input),
        Mode::Cbc => {
            cbc::Decryptor::<C>::new(key.into(), iv.into()).decrypt_padded_vec_mut::<Pkcs7>(input)
        }
        Mode::Gcm => {
            let cipher = AesGcm::<C, U12>::new(key.into());
            return match cipher.decrypt(iv.into(), Payload { msg: input, aad }) {
                Ok(decrypted) => Ok(decrypted),
                Err(_) => crypto_error("Tag mismatch"),
            };
        }
    });
    decrypted.or_else(|_| crypto_error("Given final block not properly padded"))
}
