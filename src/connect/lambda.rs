// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Functions that take lambda functions, which `pyspark.sql.functions` sends as expressions.

use std::sync::Arc;

use datafusion::arrow::datatypes::FieldRef;
use datafusion::common::{DFSchema, Result};
use datafusion::logical_expr::expr::{HigherOrderFunction, Lambda, LambdaVariable};
use datafusion::logical_expr::type_coercion::functions::value_fields_with_higher_order_udf;
use datafusion::logical_expr::{Expr, ExprSchemable, LambdaParametersProgress, ValueOrLambda};

use super::plan::{not_impl, plan_err, required, Planner};
use super::proto::expression::{self as pe, ExprType};
use super::proto::Expression;

fn as_lambda(e: &Expression) -> Option<&pe::LambdaFunction> {
    match &e.expr_type {
        Some(ExprType::LambdaFunction(f)) => Some(f),
        _ => None,
    }
}

pub(super) fn has_lambda(args: &[Expression]) -> bool {
    args.iter().any(|a| as_lambda(a).is_some())
}

pub(super) fn variable_name(v: &pe::UnresolvedNamedLambdaVariable) -> String {
    v.name_parts.join(".")
}

impl Planner {
    pub(super) fn higher_order_function(
        &self,
        name: &str,
        args: &[Expression],
        schema: &DFSchema,
    ) -> Result<Expr> {
        let Some(func) = self.state.higher_order_functions().get(name).cloned() else {
            return not_impl(format!("a lambda function as an argument of {name}"));
        };
        let mut planned = vec![];
        let mut fields = vec![];
        for arg in args {
            if as_lambda(arg).is_some() {
                planned.push(None);
                fields.push(ValueOrLambda::Lambda(None));
            } else {
                let e = self.expr(arg, schema)?;
                fields.push(ValueOrLambda::Value(e.to_field(schema)?.1));
                planned.push(Some(e));
            }
        }
        let fields = value_fields_with_higher_order_udf(&fields, &func)?;
        // None of Spark's functions needs the result of a lambda function to find its parameters.
        let LambdaParametersProgress::Complete(params) = func.lambda_parameters(0, &fields)? else {
            return not_impl(format!("the parameters of the lambda functions of {name}"));
        };
        let mut params = params.into_iter();
        let args = args
            .iter()
            .zip(planned)
            .map(|(arg, planned)| match (planned, as_lambda(arg)) {
                (Some(e), _) => Ok(e),
                (None, Some(f)) => self.lambda(f, params.next().unwrap_or_default(), schema),
                (None, None) => unreachable!("an argument is a value or a lambda function"),
            })
            .collect::<Result<Vec<_>>>()?;
        Ok(Expr::HigherOrderFunction(HigherOrderFunction::new(
            func, args,
        )))
    }

    fn lambda(
        &self,
        f: &pe::LambdaFunction,
        params: Vec<FieldRef>,
        schema: &DFSchema,
    ) -> Result<Expr> {
        if f.arguments.len() > params.len() {
            return plan_err(format!(
                "[INVALID_LAMBDA_FUNCTION_CALL.NUM_ARGS_MISMATCH] Invalid lambda function call. A \
                 higher order function expects {} arguments, but got {}. SQLSTATE: 42K0D",
                f.arguments.len(),
                params.len()
            ));
        }
        let names: Vec<String> = f.arguments.iter().map(variable_name).collect();
        // PySpark gives every variable a name of its own, so these hide none of an outer function.
        for (name, field) in names.iter().zip(params) {
            let field = Arc::new(field.as_ref().clone().with_name(name));
            self.lambda_params().insert(name.clone(), field);
        }
        let body = self.expr(required(&f.function, "lambda function body")?, schema)?;
        Ok(Expr::Lambda(Lambda::new(names, body)))
    }

    pub(super) fn lambda_variable(&self, v: &pe::UnresolvedNamedLambdaVariable) -> Result<Expr> {
        let name = variable_name(v);
        let field = self.lambda_params().get(&name).cloned();
        match field {
            Some(field) => Ok(Expr::LambdaVariable(LambdaVariable::new(name, Some(field)))),
            None => plan_err(format!("cannot resolve the lambda variable {name}")),
        }
    }
}
