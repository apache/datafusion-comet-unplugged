// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

//! `sum`, `try_sum` and `avg` where those of DataFusion and datafusion-spark differ from Spark's.
//! The rest is theirs.

use std::mem::size_of;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use datafusion::arrow::array::{Array, ArrayRef, AsArray, BooleanArray};
use datafusion::arrow::datatypes::{DataType, FieldRef, Int64Type};
use datafusion::common::{exec_err, plan_err, Result, ScalarValue};
use datafusion::functions_aggregate::average::avg_udaf;
use datafusion::functions_aggregate::sum::sum_udaf;
use datafusion::logical_expr::expr::AggregateFunction;
use datafusion::logical_expr::function::{AccumulatorArgs, StateFieldsArgs};
use datafusion::logical_expr::utils::AggregateOrderSensitivity;
use datafusion::logical_expr::{
    Accumulator, AggregateUDF, AggregateUDFImpl, DistinctHandling, EmitTo, Expr, GroupSelection,
    GroupsAccumulator, Operator, ReversedUDAF, SetMonotonicity, Signature,
};
use datafusion_functions_aggregate_common::aggregate::groups_accumulator::prim_op::PrimitiveGroupsAccumulator;

/// Without ANSI mode, `sum` is replaced with this one, which wraps. See
/// [`crate::optimizer::WrappingSums`].
pub const WRAPPING_SUM: &str = "wrapping_sum";

/// `sum` and `try_sum` of integers that notice an overflow, and Spark's type for `avg`.
pub fn total_functions() -> Vec<Arc<AggregateUDF>> {
    let try_sum = datafusion_spark::function::aggregate::try_sum();
    [
        ("sum", Kind::Checked, sum_udaf()),
        (WRAPPING_SUM, Kind::Wrapping, sum_udaf()),
        ("try_sum", Kind::Try, try_sum),
        ("avg", Kind::Average, avg_udaf()),
    ]
    .map(|(name, kind, inner)| Arc::new(AggregateUDF::new_from_impl(Total { name, kind, inner })))
    .into()
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum Kind {
    Checked,
    Wrapping,
    Try,
    Average,
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct Total {
    name: &'static str,
    kind: Kind,
    inner: Arc<AggregateUDF>,
}

impl Total {
    /// Whether this module has the accumulator.
    fn is_ours(&self, args: &AccumulatorArgs) -> bool {
        matches!(self.kind, Kind::Checked | Kind::Try)
            && !args.is_distinct
            && args.return_type() == &DataType::Int64
    }
}

impl AggregateUDFImpl for Total {
    fn name(&self) -> &str {
        self.name
    }

    fn signature(&self) -> &Signature {
        self.inner.signature()
    }

    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        self.inner.coerce_types(arg_types)
    }

    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType> {
        match (self.kind, arg_types) {
            (Kind::Average, [DataType::Decimal128(p, s)]) => {
                Ok(DataType::Decimal128(38.min(p + 4), 38.min(s + 4)))
            }
            _ => self.inner.return_type(arg_types),
        }
    }

    fn accumulator(&self, args: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
        // The state of `try_sum` has another field, so only its sliding accumulator is ours.
        if self.kind == Kind::Checked && self.is_ours(&args) {
            return Ok(Box::new(IntegerSum::new(self.kind)));
        }
        self.inner.accumulator(args)
    }

    fn create_sliding_accumulator(&self, args: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
        if self.is_ours(&args) {
            return Ok(Box::new(IntegerSum::new(self.kind)));
        }
        self.inner.create_sliding_accumulator(args)
    }

    fn state_fields(&self, args: StateFieldsArgs) -> Result<Vec<FieldRef>> {
        self.inner.state_fields(args)
    }

    fn groups_accumulator_supported(&self, args: AccumulatorArgs) -> bool {
        self.inner.groups_accumulator_supported(args)
    }

    fn create_groups_accumulator(
        &self,
        args: AccumulatorArgs,
    ) -> Result<Box<dyn GroupsAccumulator>> {
        if self.kind == Kind::Checked && self.is_ours(&args) {
            return Ok(Box::new(integer_sums()));
        }
        self.inner.create_groups_accumulator(args)
    }

    fn order_sensitivity(&self) -> AggregateOrderSensitivity {
        self.inner.order_sensitivity()
    }

    fn reverse_expr(&self) -> ReversedUDAF {
        ReversedUDAF::Identical
    }

    fn simplify_expr_op_literal(
        &self,
        function: &AggregateFunction,
        arg: &Expr,
        op: Operator,
        literal: &Expr,
        arg_is_left: bool,
    ) -> Result<Option<Expr>> {
        self.inner
            .simplify_expr_op_literal(function, arg, op, literal, arg_is_left)
    }

    fn set_monotonicity(&self, data_type: &DataType) -> SetMonotonicity {
        self.inner.inner().set_monotonicity(data_type)
    }

    fn distinct_handling(&self) -> DistinctHandling {
        self.inner.inner().distinct_handling()
    }
}

fn overflow<T>() -> Result<T> {
    exec_err!(
        "[ARITHMETIC_OVERFLOW] long overflow. Use 'try_sum' to tolerate overflow and return NULL \
         instead. If necessary set \"spark.sql.ansi.enabled\" to \"false\" to bypass this error. \
         SQLSTATE: 22003"
    )
}

/// The sum of one group or window frame, which is exact.
#[derive(Debug)]
struct IntegerSum {
    kind: Kind,
    sum: i128,
    count: usize,
}

impl IntegerSum {
    fn new(kind: Kind) -> Self {
        Self {
            kind,
            sum: 0,
            count: 0,
        }
    }
}

fn total(values: &ArrayRef) -> (i128, usize) {
    let values = values.as_primitive::<Int64Type>();
    let sum = values.iter().flatten().map(i128::from).sum();
    (sum, values.len() - values.null_count())
}

impl Accumulator for IntegerSum {
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        let (sum, count) = total(&values[0]);
        self.sum += sum;
        self.count += count;
        Ok(())
    }

    fn retract_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        let (sum, count) = total(&values[0]);
        self.sum -= sum;
        self.count -= count;
        Ok(())
    }

    fn supports_retract_batch(&self) -> bool {
        true
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
        self.update_batch(states)
    }

    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        if self.kind == Kind::Try {
            return plan_err!("The sliding accumulator of try_sum has no state");
        }
        Ok(vec![self.evaluate()?])
    }

    fn evaluate(&mut self) -> Result<ScalarValue> {
        if self.count == 0 {
            return Ok(ScalarValue::Int64(None));
        }
        match i64::try_from(self.sum) {
            Ok(sum) => Ok(sum.into()),
            Err(_) if self.kind == Kind::Try => Ok(ScalarValue::Int64(None)),
            Err(_) => overflow(),
        }
    }

    fn size(&self) -> usize {
        size_of::<Self>()
    }
}

/// DataFusion's accumulator for sums of groups, with a flag that its addition sets on overflow.
struct IntegerSums<G> {
    inner: G,
    overflowed: Arc<AtomicBool>,
}

fn integer_sums() -> IntegerSums<impl GroupsAccumulator> {
    let overflowed = Arc::new(AtomicBool::new(false));
    let flag = Arc::clone(&overflowed);
    let add = move |sum: &mut i64, value: i64| {
        let (total, overflow) = sum.overflowing_add(value);
        *sum = total;
        if overflow {
            flag.store(true, Ordering::Relaxed);
        }
    };
    IntegerSums {
        inner: PrimitiveGroupsAccumulator::<Int64Type, _>::new(&DataType::Int64, add),
        overflowed,
    }
}

impl<G: GroupsAccumulator> GroupsAccumulator for IntegerSums<G> {
    fn update_batch(
        &mut self,
        values: &[ArrayRef],
        groups: &[usize],
        filter: Option<&BooleanArray>,
        total_num_groups: usize,
    ) -> Result<()> {
        self.inner
            .update_batch(values, groups, filter, total_num_groups)?;
        if self.overflowed.load(Ordering::Relaxed) {
            return overflow();
        }
        Ok(())
    }

    fn merge_batch(
        &mut self,
        values: &[ArrayRef],
        groups: &[usize],
        total_num_groups: usize,
    ) -> Result<()> {
        self.update_batch(values, groups, None, total_num_groups)
    }

    fn evaluate(&mut self, emit_to: EmitTo) -> Result<ArrayRef> {
        self.inner.evaluate(emit_to)
    }

    fn evaluate_preserving(&mut self, selection: GroupSelection<'_>) -> Result<ArrayRef> {
        self.inner.evaluate_preserving(selection)
    }

    fn supports_evaluate_preserving(&self) -> bool {
        self.inner.supports_evaluate_preserving()
    }

    fn state(&mut self, emit_to: EmitTo) -> Result<Vec<ArrayRef>> {
        self.inner.state(emit_to)
    }

    fn state_preserving(&mut self, selection: GroupSelection<'_>) -> Result<Vec<ArrayRef>> {
        self.inner.state_preserving(selection)
    }

    fn supports_state_preserving(&self) -> bool {
        self.inner.supports_state_preserving()
    }

    fn convert_to_state(
        &self,
        values: &[ArrayRef],
        filter: Option<&BooleanArray>,
    ) -> Result<Vec<ArrayRef>> {
        self.inner.convert_to_state(values, filter)
    }

    fn size(&self) -> usize {
        self.inner.size()
    }

    fn shrink_to_fit(&mut self) {
        self.inner.shrink_to_fit()
    }
}
