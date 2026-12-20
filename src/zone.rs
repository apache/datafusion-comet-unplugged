// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! The time zone of the session, for timestamps whose type has another one.
//!
//! Spark's `timestamp` has no zone, and functions use the one of the session. Arrow's has one, which
//! is UTC for the columns of most files. The rule of this module gives the arguments of functions
//! and casts the zone of the session, and the results the type that they had. It leaves comparisons
//! alone, since they do not depend on the zone, and can skip data only with the column itself.

use std::sync::Arc;

use datafusion::arrow::datatypes::{DataType, TimeUnit};
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::common::{DFSchema, Result};
use datafusion::logical_expr::expr::{Cast, TryCast};
use datafusion::logical_expr::expr_rewriter::NamePreserver;
use datafusion::logical_expr::utils::merge_schema;
use datafusion::logical_expr::{cast, try_cast, BinaryExpr, Expr, ExprSchemable, LogicalPlan};
use datafusion::optimizer::AnalyzerRule;

/// Makes expressions use the time zone of the session.
#[derive(Debug, Default)]
pub struct SessionZone;

impl AnalyzerRule for SessionZone {
    fn name(&self) -> &str {
        "session_zone"
    }

    fn analyze(&self, plan: LogicalPlan, config: &ConfigOptions) -> Result<LogicalPlan> {
        let Some(zone) = &config.execution.time_zone else {
            return Ok(plan);
        };
        let zone: Arc<str> = zone.as_str().into();
        let plan = plan.transform_up_with_subqueries(|plan| {
            let mut schema = merge_schema(&plan.inputs());
            // A plan that was optimized before has filters in its scans.
            if let LogicalPlan::TableScan(scan) = &plan {
                let columns = scan.source.schema();
                let name = scan.table_name.clone();
                schema.merge(&DFSchema::try_from_qualified_schema(name, &columns)?);
            }
            let of = Zoned {
                schema: &schema,
                zone: &zone,
            };
            let names = NamePreserver::new(&plan);
            plan.map_expressions(|expr| {
                let name = names.save(&expr);
                let expr = expr.transform_up(|e| of.rewrite(e))?;
                Ok(expr.update_data(|e| name.restore(e)))
            })
        })?;
        Ok(plan.data)
    }
}

struct Zoned<'a> {
    schema: &'a DFSchema,
    zone: &'a Arc<str>,
}

impl Zoned<'_> {
    /// The unit of a timestamp in another zone than that of the session.
    fn other(&self, t: &DataType) -> Option<TimeUnit> {
        match t {
            DataType::Timestamp(unit, Some(zone)) if zone != self.zone => Some(*unit),
            _ => None,
        }
    }

    fn session(&self, unit: TimeUnit) -> DataType {
        DataType::Timestamp(unit, Some(Arc::clone(self.zone)))
    }

    /// `e` in the zone of the session.
    fn zoned(&self, e: Expr) -> Result<Transformed<Expr>> {
        Ok(match self.other(&e.get_type(self.schema)?) {
            Some(unit) => Transformed::yes(cast(e, self.session(unit))),
            None => Transformed::no(e),
        })
    }

    fn rewrite(&self, e: Expr) -> Result<Transformed<Expr>> {
        match e {
            Expr::Cast(Cast { expr, field }) => {
                self.conversion(*expr, field.data_type().clone(), cast, |expr| {
                    Expr::Cast(Cast { expr, field })
                })
            }
            Expr::TryCast(TryCast { expr, field }) => {
                self.conversion(*expr, field.data_type().clone(), try_cast, |expr| {
                    Expr::TryCast(TryCast { expr, field })
                })
            }
            Expr::ScalarFunction(_) => self.operation(e),
            Expr::BinaryExpr(BinaryExpr { ref right, .. })
                if matches!(right.get_type(self.schema)?, DataType::Interval(_)) =>
            {
                self.operation(e)
            }
            e => Ok(Transformed::no(e)),
        }
    }

    /// A cast of `value` to the type `to`, which `rebuild` makes of another value.
    fn conversion(
        &self,
        value: Expr,
        to: DataType,
        convert: fn(Expr, DataType) -> Expr,
        rebuild: impl FnOnce(Box<Expr>) -> Expr,
    ) -> Result<Transformed<Expr>> {
        let from = value.get_type(self.schema)?;
        let to_timestamp = matches!(to, DataType::Timestamp(_, Some(_)));
        if matches!(from, DataType::Timestamp(_, Some(_))) {
            // A timestamp in another zone is the same one.
            if to_timestamp {
                return Ok(Transformed::no(rebuild(Box::new(value))));
            }
            let value = self.zoned(value)?;
            return Ok(value.update_data(|v| rebuild(Box::new(v))));
        }
        Ok(match self.other(&to) {
            Some(unit) => {
                let value = convert(value, self.session(unit));
                Transformed::yes(rebuild(Box::new(value)))
            }
            None => Transformed::no(rebuild(Box::new(value))),
        })
    }

    /// A function or an operator, with its operands in the zone of the session.
    fn operation(&self, e: Expr) -> Result<Transformed<Expr>> {
        let zoned = e.clone().map_children(|child| self.zoned(child))?;
        if !zoned.transformed {
            return Ok(Transformed::no(e));
        }
        let before = e.get_type(self.schema)?;
        let after = zoned.data.get_type(self.schema)?;
        Ok(if before == after {
            zoned
        } else if self.other(&before).is_some() {
            zoned.update_data(|z| cast(z, before))
        } else {
            // It only puts its arguments together, such as `array`.
            Transformed::no(e)
        })
    }
}
