// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Spark functions that are in pull requests to datafusion-spark. See `VENDORED.md`.
//!
//! The modules have the paths that they have in datafusion-spark, so that the files can be copied
//! as they are.

pub mod function;

use datafusion_expr::{HigherOrderUDF, ScalarUDF};
use std::sync::Arc;

/// The scalar functions of this crate.
pub fn scalar_functions() -> Vec<Arc<ScalarUDF>> {
    vec![
        Arc::new(ScalarUDF::new_from_impl(
            function::array::sort_array::SparkSortArray::new(),
        )),
        Arc::new(ScalarUDF::new_from_impl(
            function::json::get_json_object::GetJsonObject::new(),
        )),
    ]
}

/// The functions of this crate that take lambda functions.
pub fn higher_order_functions() -> Vec<Arc<HigherOrderUDF>> {
    vec![Arc::new(HigherOrderUDF::new_from_impl(
        function::lambda::filter::SparkFilter::new(),
    ))]
}
