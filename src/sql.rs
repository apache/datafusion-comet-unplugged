// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! Plans Spark SQL with `datafusion-spark-sql` (`crates/sql`), and DataFusion's own statements,
//! such as `CREATE EXTERNAL TABLE` and `COPY`, with DataFusion.
//!
//! A query that `datafusion-spark-sql` cannot plan is an error. DataFusion could plan some of
//! them, but not always with Spark's meaning: it ignores `TABLESAMPLE`, for one.

use std::sync::Arc;

use datafusion::common::config::Dialect;
use datafusion::common::{plan_err, DFSchema};
use datafusion::error::Result;
use datafusion::execution::SessionState;
use datafusion::logical_expr::{Expr, LogicalPlan};
use datafusion::sql::parser::Statement as DFStatement;
use datafusion::sql::sqlparser::ast::Statement;
use datafusion_spark_sql::ast::Statement as SparkStatement;
use datafusion_spark_sql::lexer::tokenize;
use datafusion_spark_sql::session::SparkSql;

use crate::create_function::SqlFunctions;
use crate::expand::Expander;

/// The parser and planner, with the functions of [`crate::expand`] and the statements of
/// [`crate::create_function`].
fn spark_sql() -> SparkSql {
    SparkSql::new()
        .with_parser_extension(Arc::new(SqlFunctions))
        .with_planner_extension(Arc::new(Expander))
        .with_planner_extension(Arc::new(SqlFunctions))
}

/// Plans the one statement in `sql`, in the dialect of the session's settings.
pub async fn plan_sql(state: &SessionState, sql: &str) -> Result<LogicalPlan> {
    let options = state.config_options();
    if options.sql_parser.dialect != Dialect::Spark {
        return state.create_logical_plan(sql).await;
    }
    let spark = spark_sql();
    let error = match spark.parse(sql) {
        Ok(statements) => {
            return match statements.as_slice() {
                [statement] => spark.statement_to_plan(state, statement).await,
                [] => plan_err!("No SQL statements were provided in the query string"),
                _ => plan_err!("Expected one SQL statement, found {}", statements.len()),
            }
        }
        Err(e) => e,
    };
    match state.sql_to_statement(sql, &options.sql_parser.dialect) {
        Ok(statement) if !has_query(&statement) => state.statement_to_plan(statement).await,
        _ => Err(error),
    }
}

/// The one statement in `sql`, if it is `SET` or `RESET` in the dialect of Spark.
pub fn setting(state: &SessionState, sql: &str) -> Option<SparkStatement> {
    if state.config_options().sql_parser.dialect != Dialect::Spark {
        return None;
    }
    let mut statements = spark_sql().parse(sql).ok()?;
    let statement = statements.pop().filter(|_| statements.is_empty())?;
    use SparkStatement::{ResetConfig, SetConfig};
    matches!(statement, SetConfig { .. } | ResetConfig { .. }).then_some(statement)
}

/// Plans the one expression in `sql`, which may have an alias.
pub fn plan_expr(state: &SessionState, sql: &str, schema: &DFSchema) -> Result<Expr> {
    if state.config_options().sql_parser.dialect != Dialect::Spark {
        return state.create_logical_expr(sql, schema);
    }
    spark_sql().create_logical_expr(state, sql, schema)
}

/// True for the statements that hold a query or expressions, which only `datafusion-spark-sql`
/// plans as Spark does.
fn has_query(statement: &DFStatement) -> bool {
    match statement {
        // `COPY (query) TO` is not Spark's. DataFusion plans the query in it.
        DFStatement::CreateExternalTable(_)
        | DFStatement::CreateExternalCatalog(_)
        | DFStatement::CopyTo(_)
        | DFStatement::Reset(_) => false,
        DFStatement::Explain(_) => true,
        DFStatement::Statement(s) => !matches!(
            s.as_ref(),
            Statement::ShowVariable { .. } | Statement::ShowTables { .. } | Statement::Set(_)
        ),
    }
}

/// The statements of a script, which semicolons end.
pub fn split_statements(sql: &str) -> Result<Vec<&str>> {
    let tokens = tokenize(sql).map_err(|e| {
        datafusion::error::DataFusionError::External(Box::new(e.with_location(sql)))
    })?;
    let mut statements = vec![];
    // From the first token of a statement to the end of its last one.
    let mut current: Option<(usize, usize)> = None;
    for token in &tokens {
        let (start, end) = (token.span.start as usize, token.span.end as usize);
        if token.is_op(";") || start == end {
            statements.extend(current.take().map(|(start, end)| &sql[start..end]));
        } else {
            current = Some((current.map_or(start, |(start, _)| start), end));
        }
    }
    statements.extend(current.map(|(start, end)| &sql[start..end]));
    Ok(statements)
}

/// True for the plans of statements that are run for their effect, not for rows.
pub fn is_command(plan: &LogicalPlan) -> bool {
    matches!(
        plan,
        LogicalPlan::Ddl(_)
            | LogicalPlan::Statement(_)
            | LogicalPlan::Dml(_)
            | LogicalPlan::Copy(_)
    )
}

#[cfg(test)]
mod tests {
    use super::split_statements;

    #[test]
    fn splits_scripts_at_semicolons() {
        assert_eq!(
            split_statements("SELECT ';' -- a; b\n; ;\nSELECT `a;b` /* ; */ FROM t").unwrap(),
            ["SELECT ';'", "SELECT `a;b` /* ; */ FROM t"]
        );
        assert!(split_statements(" -- nothing\n;").unwrap().is_empty());
    }
}
