// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Spark's `CREATE FUNCTION ... RETURN expr` and `DROP FUNCTION`, for SQL functions, from
//! [datafusion_sql_functions](https://github.com/milenkovicm/datafusion_sql_functions).
//!
//! The statements are parsed and planned by [SqlFunctions]. The functions are made by
//! [SqlFunctionFactory], which also serves DataFusion's own `CREATE FUNCTION`:
//!
//! ```rust
//! # use datafusion::execution::SessionStateBuilder;
//! # use datafusion::prelude::SessionContext;
//! # use comet_unplugged::create_function::with_sql_udf_support;
//! # #[tokio::main(flavor = "current_thread")]
//! # async fn main() -> datafusion::common::Result<()> {
//! let state = with_sql_udf_support(SessionStateBuilder::new().with_default_features()).build();
//! let ctx = SessionContext::new_with_state(state);
//!
//! ctx.sql("CREATE FUNCTION our_sub(a BIGINT, b BIGINT) RETURNS BIGINT RETURN $a - $b")
//!     .await?;
//! ctx.sql("CREATE FUNCTION my_avg(DOUBLE) RETURNS DOUBLE RETURN sum($1) / count($1)")
//!     .await?;
//!
//! ctx.sql("SELECT our_sub(21, 12)").await?.show().await?;
//! # Ok(())
//! # }
//! ```
//!
//! Arguments are `$1`, `$2`, ... placeholders in the body, which carry their types. DataFusion's
//! SQL planner makes them of `$name`, and Spark, which names the arguments, of bare argument names.
//!
//! Functions are macros: every call is replaced with the function body during planning, so there
//! is no runtime overhead. Scalar functions are expanded by the regular expression simplifier,
//! aggregate functions by [ExpandSqlUdafRule].
//!
//! Output columns keep the name of the call (`udf_sub(t.a,t.b)`) unless the query aliases them.
//! Calls nested in other expressions or predicates show up as their expanded body in plans, e.g.
//! `Filter: t.a - t.b > Int64(0)`.
//!
//! A function lives as long as the session, with or without `TEMPORARY`: there is no catalog to
//! keep it in.

mod analyzer;
mod definition;
mod factory;

use std::fmt;
use std::sync::Arc;

use datafusion::arrow::datatypes::Field;
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::common::{not_impl_err, plan_err, DFSchema, Result};
use datafusion::execution::SessionStateBuilder;
use datafusion::logical_expr::expr::Placeholder;
use datafusion::logical_expr::{
    AggregateUDF, CreateFunction, CreateFunctionBody, DdlStatement, DropFunction, EmptyRelation,
    Expr, LogicalPlan, OperateFunctionArg, ScalarUDF, Volatility,
};
use datafusion::sql::sqlparser::ast::Ident as SqlIdent;
use datafusion_spark_sql::ast::{self, ExtensionNode, Statement};
use datafusion_spark_sql::parser::{PResult, Parser, ParserExtension};
use datafusion_spark_sql::planner::{PlannerExtension, PlanningContext};
use datafusion_spark_sql::write_string;

pub use analyzer::ExpandSqlUdafRule;
pub use definition::{SqlUdfDefinition, SqlUdfKind};
pub use factory::SqlFunctionFactory;

/// True if `udf` stands in for a scalar function made by `CREATE FUNCTION`.
pub fn is_sql_function(udf: &ScalarUDF) -> bool {
    udf.inner()
        .downcast_ref::<definition::ScalarFunctionWrapper>()
        .is_some()
}

/// True if `udaf` stands in for an aggregate function made by `CREATE FUNCTION`.
pub fn is_sql_aggregate_function(udaf: &AggregateUDF) -> bool {
    udaf.inner()
        .downcast_ref::<definition::AggregateFunctionWrapper>()
        .is_some()
}

/// Configures a [SessionStateBuilder] with SQL UDF support: registers [SqlFunctionFactory] and
/// appends [ExpandSqlUdafRule] after the default analyzer rules.
pub fn with_sql_udf_support(builder: SessionStateBuilder) -> SessionStateBuilder {
    builder
        .with_function_factory(Some(Arc::new(SqlFunctionFactory::default())))
        .with_analyzer_rule(Arc::new(ExpandSqlUdafRule::default()))
}

/// Parses and plans the statements of SQL functions.
#[derive(Debug)]
pub struct SqlFunctions;

/// `CREATE [OR REPLACE] [TEMPORARY] FUNCTION [IF NOT EXISTS] name (args) [RETURNS type]
/// [characteristics] RETURN expr`
#[derive(Debug, Clone, PartialEq)]
struct CreateSqlFunction {
    or_replace: bool,
    temporary: bool,
    if_not_exists: bool,
    name: ast::Ident,
    args: Vec<Argument>,
    return_type: Option<ast::DataType>,
    /// `DETERMINISTIC` is `Some(true)`, `NOT DETERMINISTIC` is `Some(false)`.
    deterministic: Option<bool>,
    comment: Option<String>,
    body: ast::Expr,
}

#[derive(Debug, Clone, PartialEq)]
struct Argument {
    name: ast::Ident,
    data_type: ast::DataType,
    default: Option<ast::Expr>,
    comment: Option<String>,
}

/// `DROP [TEMPORARY] FUNCTION [IF EXISTS] name`
#[derive(Debug, Clone, PartialEq)]
struct DropSqlFunction {
    temporary: bool,
    if_exists: bool,
    name: ast::Ident,
}

impl ParserExtension for SqlFunctions {
    fn parse_statement(&self, p: &mut Parser<'_>) -> PResult<Option<Statement>> {
        if p.eat_keyword("CREATE") {
            let or_replace = p.eat_keywords(&["OR", "REPLACE"]);
            let temporary = p.eat_keyword("TEMPORARY") || p.eat_keyword("TEMP");
            if !p.eat_keyword("FUNCTION") {
                return Ok(None);
            }
            let node = parse_create(p, or_replace, temporary)?;
            return Ok(Some(Statement::Extension(ExtensionNode::new(node))));
        }
        if p.eat_keyword("DROP") {
            let temporary = p.eat_keyword("TEMPORARY") || p.eat_keyword("TEMP");
            if !p.eat_keyword("FUNCTION") {
                return Ok(None);
            }
            let if_exists = p.eat_keywords(&["IF", "EXISTS"]);
            let name = parse_function_name(p)?;
            let node = DropSqlFunction {
                temporary,
                if_exists,
                name,
            };
            return Ok(Some(Statement::Extension(ExtensionNode::new(node))));
        }
        Ok(None)
    }
}

/// A function name. Spark keeps a function that is not temporary in a schema, and this project
/// has none for functions.
fn parse_function_name(p: &mut Parser<'_>) -> PResult<ast::Ident> {
    let name = p.parse_object_name()?;
    match <[ast::Ident; 1]>::try_from(name.0) {
        Ok([name]) => Ok(name),
        Err(_) => Err(p.error("A function name with a schema is not supported yet")),
    }
}

fn parse_create(
    p: &mut Parser<'_>,
    or_replace: bool,
    temporary: bool,
) -> PResult<CreateSqlFunction> {
    let if_not_exists = p.eat_keywords(&["IF", "NOT", "EXISTS"]);
    let name = parse_function_name(p)?;
    p.expect_op("(")?;
    let args = if p.eat_op(")") {
        vec![]
    } else {
        let args = p.parse_comma_separated(|p| {
            let name = p.parse_ident()?;
            let data_type = p.parse_data_type()?;
            let default = if p.eat_keyword("DEFAULT") {
                Some(p.parse_expr()?)
            } else {
                None
            };
            let comment = if p.eat_keyword("COMMENT") {
                Some(p.parse_string()?)
            } else {
                None
            };
            Ok(Argument {
                name,
                data_type,
                default,
                comment,
            })
        })?;
        p.expect_op(")")?;
        args
    };
    let return_type = if p.eat_keyword("RETURNS") {
        if p.at_keyword("TABLE") {
            return Err(p.error("A SQL function that returns a table is not supported yet"));
        }
        Some(p.parse_data_type()?)
    } else {
        None
    };
    let (mut deterministic, mut comment) = (None, None);
    loop {
        if p.eat_keywords(&["LANGUAGE", "SQL"]) {
        } else if p.at_keyword("LANGUAGE") {
            return Err(p.error("Only SQL functions are supported, with LANGUAGE SQL"));
        } else if p.eat_keyword("DETERMINISTIC") {
            deterministic = Some(true);
        } else if p.eat_keywords(&["NOT", "DETERMINISTIC"]) {
            deterministic = Some(false);
        } else if p.eat_keyword("COMMENT") {
            comment = Some(p.parse_string()?);
        } else if p.eat_keywords(&["CONTAINS", "SQL"])
            || p.eat_keywords(&["READS", "SQL", "DATA"])
            || p.eat_keywords(&["SQL", "SECURITY", "DEFINER"])
        {
            // They say what the body does, which planning the body finds out.
        } else {
            break;
        }
    }
    p.expect_keyword("RETURN")?;
    if p.at_query_start() {
        return Err(p.error("A SQL function with a query as its body is not supported yet"));
    }
    let body = p.parse_expr()?;
    Ok(CreateSqlFunction {
        or_replace,
        temporary,
        if_not_exists,
        name,
        args,
        return_type,
        deterministic,
        comment,
        body,
    })
}

fn write_comment(f: &mut fmt::Formatter<'_>, comment: &Option<String>) -> fmt::Result {
    if let Some(comment) = comment {
        write!(f, " COMMENT ")?;
        write_string(f, comment)?;
    }
    Ok(())
}

impl fmt::Display for CreateSqlFunction {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "CREATE ")?;
        if self.or_replace {
            write!(f, "OR REPLACE ")?;
        }
        if self.temporary {
            write!(f, "TEMPORARY ")?;
        }
        write!(f, "FUNCTION ")?;
        if self.if_not_exists {
            write!(f, "IF NOT EXISTS ")?;
        }
        write!(f, "{}(", self.name)?;
        for (i, arg) in self.args.iter().enumerate() {
            if i > 0 {
                write!(f, ", ")?;
            }
            write!(f, "{} {}", arg.name, arg.data_type)?;
            if let Some(default) = &arg.default {
                write!(f, " DEFAULT {default}")?;
            }
            write_comment(f, &arg.comment)?;
        }
        write!(f, ")")?;
        if let Some(return_type) = &self.return_type {
            write!(f, " RETURNS {return_type}")?;
        }
        match self.deterministic {
            Some(true) => write!(f, " DETERMINISTIC")?,
            Some(false) => write!(f, " NOT DETERMINISTIC")?,
            None => {}
        }
        write_comment(f, &self.comment)?;
        write!(f, " RETURN {}", self.body)
    }
}

impl fmt::Display for DropSqlFunction {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "DROP ")?;
        if self.temporary {
            write!(f, "TEMPORARY ")?;
        }
        write!(f, "FUNCTION ")?;
        if self.if_exists {
            write!(f, "IF EXISTS ")?;
        }
        write!(f, "{}", self.name)
    }
}

impl PlannerExtension for SqlFunctions {
    fn plan_statement(
        &self,
        node: &ExtensionNode,
        planner: &dyn PlanningContext,
    ) -> Result<Option<LogicalPlan>> {
        if let Some(create) = node.downcast_ref::<CreateSqlFunction>() {
            return plan_create(create, planner).map(Some);
        }
        if let Some(drop) = node.downcast_ref::<DropSqlFunction>() {
            return plan_drop(drop, planner).map(Some);
        }
        Ok(None)
    }
}

/// Function names are not case sensitive in Spark.
fn function_name(name: &ast::Ident) -> String {
    name.value.to_lowercase()
}

/// `Some(true)` for a function made by `CREATE FUNCTION`, `Some(false)` for another one, and
/// `None` if there is no function of that name.
fn is_sql(name: &str, planner: &dyn PlanningContext) -> Option<bool> {
    let provider = planner.context_provider();
    if let Some(udf) = provider.get_function_meta(name) {
        return Some(is_sql_function(&udf));
    }
    if let Some(udaf) = provider.get_aggregate_meta(name) {
        return Some(is_sql_aggregate_function(&udaf));
    }
    provider.get_window_meta(name).map(|_| false)
}

/// A plan that does nothing and returns no rows.
fn nothing() -> LogicalPlan {
    LogicalPlan::EmptyRelation(EmptyRelation {
        produce_one_row: false,
        schema: Arc::new(DFSchema::empty()),
    })
}

fn plan_create(create: &CreateSqlFunction, planner: &dyn PlanningContext) -> Result<LogicalPlan> {
    let name = function_name(&create.name);
    match is_sql(&name, planner) {
        Some(false) => {
            return plan_err!(
                "Cannot create the function `{name}`: a built-in function has that name"
            )
        }
        Some(true) if create.if_not_exists => return Ok(nothing()),
        Some(true) if !create.or_replace => {
            return plan_err!(
            "The function `{name}` already exists, use CREATE OR REPLACE FUNCTION to replace it"
        )
        }
        _ => {}
    }

    // The body is planned as an expression over a row whose columns are the arguments, and the
    // columns are then replaced by placeholders.
    let mut fields = Vec::with_capacity(create.args.len());
    for arg in &create.args {
        let arg_name = arg.name.value.to_lowercase();
        if fields.iter().any(|f: &Field| f.name() == &arg_name) {
            return plan_err!("The function `{name}` has two arguments named `{arg_name}`");
        }
        let data_type = planner.plan_data_type(&arg.data_type)?;
        fields.push(Field::new(arg_name, data_type, true));
    }
    let schema = DFSchema::try_from(datafusion::arrow::datatypes::Schema::new(fields.clone()))?;
    let placeholders = |expr: Expr| -> Result<Expr> {
        expr.transform(|e| match e {
            Expr::Column(column) if column.relation.is_none() => {
                match fields.iter().position(|f| f.name() == &column.name) {
                    Some(i) => Ok(Transformed::yes(Expr::Placeholder(
                        Placeholder::new_with_field(
                            format!("${}", i + 1),
                            Some(Arc::new(fields[i].clone())),
                        ),
                    ))),
                    None => plan_err!("`{}` is not an argument of `{name}`", column.name),
                }
            }
            Expr::Column(column) => {
                plan_err!("`{column}` is not an argument of `{name}`")
            }
            _ => Ok(Transformed::no(e)),
        })
        .map(|t| t.data)
    };

    let mut args = Vec::with_capacity(create.args.len());
    for (arg, field) in create.args.iter().zip(&fields) {
        let default_expr = match &arg.default {
            Some(default) => Some(placeholders(planner.plan_expr(default, &schema)?)?),
            None => None,
        };
        args.push(OperateFunctionArg {
            name: Some(SqlIdent::new(field.name())),
            data_type: field.data_type().clone(),
            default_expr,
        });
    }
    let body = placeholders(planner.plan_expr(&create.body, &schema)?)?;
    let return_type = match &create.return_type {
        Some(t) => Some(planner.plan_data_type(t)?),
        None => None,
    };
    let behavior = create
        .deterministic
        .map(|deterministic| match deterministic {
            true => Volatility::Immutable,
            false => Volatility::Volatile,
        });
    let function = CreateFunction::try_new(
        // A function of the same name is replaced only if it is a SQL function, as checked above.
        true,
        create.temporary,
        name,
        Some(args),
        return_type,
        CreateFunctionBody {
            language: Some(SqlIdent::new("sql")),
            behavior,
            function_body: Some(body),
        },
    )?;
    Ok(LogicalPlan::Ddl(DdlStatement::CreateFunction(Box::new(
        function,
    ))))
}

fn plan_drop(drop: &DropSqlFunction, planner: &dyn PlanningContext) -> Result<LogicalPlan> {
    let name = function_name(&drop.name);
    match is_sql(&name, planner) {
        Some(true) => Ok(LogicalPlan::Ddl(DdlStatement::DropFunction(DropFunction {
            name,
            if_exists: drop.if_exists,
            schema: Arc::new(DFSchema::empty()),
        }))),
        Some(false) => not_impl_err!("Cannot drop the built-in function `{name}`"),
        None if drop.if_exists => Ok(nothing()),
        None => plan_err!("The function `{name}` does not exist"),
    }
}
