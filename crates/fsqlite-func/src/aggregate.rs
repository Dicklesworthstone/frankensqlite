//! Aggregate function trait with type-erased state adapter.
//!
//! Aggregate functions accumulate a result across multiple rows (e.g.
//! `SUM`, `COUNT`, `AVG`). Each GROUP BY group gets its own state.
//!
//! # Type Erasure
//!
//! The [`FunctionRegistry`](crate::FunctionRegistry) stores aggregates as
//! `Arc<dyn AggregateFunction<State = Box<dyn Any + Send>>>`. Concrete
//! implementations use [`AggregateAdapter`] to wrap their typed state.
#![allow(clippy::unnecessary_literal_bound)]

use std::any::Any;

use fsqlite_error::Result;
use fsqlite_types::SqliteValue;

use crate::FunctionArity;

/// A built-in aggregate whose per-row step a caller may run on its
/// type-erased state directly ([`AggregateFunction::typed_step`]), without a
/// call through the trait object.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TypedAggregateStep {
    /// The built-in `count(*)`.
    CountStar,
    /// The built-in `count(X)`.
    Count,
    /// The built-in `sum(X)`.
    Sum,
}

/// An aggregate SQL function (e.g. `SUM`, `COUNT`, `AVG`).
///
/// This trait is **open** (user-implementable). Extension authors implement
/// this trait to register custom aggregate functions.
///
/// # State Lifecycle
///
/// 1. [`initial_state`](Self::initial_state) creates a fresh accumulator.
/// 2. [`step`](Self::step) is called once per row.
/// 3. [`finalize`](Self::finalize) consumes the state and returns the result.
///
/// # Send + Sync
///
/// The function object itself is shared across threads via `Arc`. The
/// `State` type must be `Send` so it can be moved between threads.
pub trait AggregateFunction: Send + Sync {
    /// The per-group accumulator type.
    type State: Send;

    /// Create a fresh accumulator (zero/identity state).
    fn initial_state(&self) -> Self::State;

    /// Process one row, updating the accumulator.
    fn step(&self, state: &mut Self::State, args: &[SqliteValue]) -> Result<()>;

    /// Process one row with per-argument subtype tags available.
    ///
    /// `arg_subtypes[i]` is the subtype of `args[i]` (0 when untagged), the same
    /// channel the scalar path exposes via `ScalarFunction::invoke_with_arg_subtypes`.
    /// The default ignores the tags and forwards to [`Self::step`]; aggregates
    /// that must preserve them (e.g. `json_group_array` embedding a nested
    /// `json_object(...)` rather than quoting it) override this.
    fn step_with_arg_subtypes(
        &self,
        state: &mut Self::State,
        args: &[SqliteValue],
        _arg_subtypes: &[u32],
    ) -> Result<()> {
        self.step(state, args)
    }

    /// The built-in step a caller may run on this function's state directly
    /// ([`TypedAggregateStep::step`]) instead of calling it. Only the built-in
    /// `count(*)`, `count(X)` and `sum(X)` report one; any other
    /// implementation, one registered under a built-in's name included, keeps
    /// the default `None` and is always called. A typed step handed a state
    /// of another type changes nothing and reports it, so the caller calls
    /// the function after all.
    fn typed_step(&self) -> Option<TypedAggregateStep> {
        None
    }

    /// Whether [`step`](Self::step) never fails and changes nothing outside
    /// its state, so that a caller may run it earlier, later or not at all
    /// relative to other work of the statement without anyone seeing a
    /// difference beyond the final result. A GROUP BY that aggregates through
    /// a hash table steps during the scan instead of after the sort, and
    /// takes that plan only when every aggregate reports this. Only the
    /// built-in `count(*)`, `count(X)`, `sum`, `total`, `avg`, `min` and `max`
    /// do; any other implementation, one registered under a built-in's name
    /// included, keeps the default `false`.
    fn step_is_pure(&self) -> bool {
        false
    }

    /// Whether the engine may use the built-in MIN/MAX accumulator operations.
    ///
    /// Opting in requires the built-in comparison semantics and an accumulator
    /// of type `Option<SqliteValue>`. Application implementations should leave
    /// this false, even when registered under the name `min` or `max`.
    fn is_builtin_min_max(&self) -> bool {
        false
    }

    /// Consume the accumulator and produce the final result.
    fn finalize(&self, state: Self::State) -> Result<SqliteValue>;

    /// The subtype this aggregate tags onto its result, if any
    /// (`json_group_array` / `json_group_object` return JSON), so an outer
    /// JSON constructor embeds the result instead of quoting it.
    fn result_subtype(&self) -> Option<u32> {
        None
    }

    /// The number of arguments this function accepts (`-1` = variadic).
    fn num_args(&self) -> i32;

    /// Minimum accepted SQL argument count for a variadic function.
    ///
    /// The default is zero. Fixed-arity functions are matched directly from
    /// [`Self::num_args`] and do not consult this method.
    fn min_args(&self) -> i32 {
        0
    }

    /// Maximum accepted SQL argument count for a variadic function.
    ///
    /// The default is unbounded. Fixed-arity functions are matched directly
    /// from [`Self::num_args`] and do not consult this method.
    fn max_args(&self) -> Option<i32> {
        None
    }

    /// Return the complete SQL-visible arity contract in one metadata call.
    ///
    /// Registries use this method exactly once before publication, preventing
    /// a reentrant or stateful [`Self::num_args`] implementation from producing
    /// a key and bounds from different observations.
    fn arity(&self) -> FunctionArity {
        let declared = self.num_args();
        FunctionArity::from_declared_args(declared, || (self.min_args(), self.max_args()))
    }

    /// The function name, used in error messages and EXPLAIN output.
    fn name(&self) -> &str;
}

/// Type-erased adapter that wraps a concrete [`AggregateFunction`] so the
/// registry can store heterogeneous aggregates behind a single trait object.
///
/// The adapter implements `AggregateFunction<State = Box<dyn Any + Send>>`,
/// boxing the concrete state on creation and downcasting on step/finalize.
pub struct AggregateAdapter<F> {
    inner: F,
}

impl<F> AggregateAdapter<F> {
    /// Wrap a concrete aggregate function for type-erased storage.
    pub const fn new(inner: F) -> Self {
        Self { inner }
    }
}

impl<F> AggregateFunction for AggregateAdapter<F>
where
    F: AggregateFunction,
    F::State: 'static,
{
    type State = Box<dyn Any + Send>;

    fn initial_state(&self) -> Self::State {
        Box::new(self.inner.initial_state())
    }

    fn step(&self, state: &mut Self::State, args: &[SqliteValue]) -> Result<()> {
        let concrete = state
            .downcast_mut::<F::State>()
            .expect("aggregate state type mismatch");
        self.inner.step(concrete, args)
    }

    fn step_with_arg_subtypes(
        &self,
        state: &mut Self::State,
        args: &[SqliteValue],
        arg_subtypes: &[u32],
    ) -> Result<()> {
        let concrete = state
            .downcast_mut::<F::State>()
            .expect("aggregate state type mismatch");
        self.inner
            .step_with_arg_subtypes(concrete, args, arg_subtypes)
    }

    fn typed_step(&self) -> Option<TypedAggregateStep> {
        self.inner.typed_step()
    }

    fn step_is_pure(&self) -> bool {
        self.inner.step_is_pure()
    }

    fn is_builtin_min_max(&self) -> bool {
        self.inner.is_builtin_min_max()
    }

    fn finalize(&self, state: Self::State) -> Result<SqliteValue> {
        let concrete = *state
            .downcast::<F::State>()
            .expect("aggregate state type mismatch");
        // Every aggregate result passes the length limit, as stock's
        // sqlite3VdbeMemSetStr does (bd-0f4rg).
        let value = self.inner.finalize(concrete)?;
        value.check_max_length()?;
        Ok(value)
    }

    fn result_subtype(&self) -> Option<u32> {
        self.inner.result_subtype()
    }

    fn num_args(&self) -> i32 {
        self.inner.num_args()
    }

    fn min_args(&self) -> i32 {
        self.inner.min_args()
    }

    fn max_args(&self) -> Option<i32> {
        self.inner.max_args()
    }

    fn arity(&self) -> FunctionArity {
        self.inner.arity()
    }

    fn name(&self) -> &str {
        self.inner.name()
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::*;

    // -- Mock: Sum aggregate --

    struct SumAgg;

    impl AggregateFunction for SumAgg {
        type State = i64;

        fn initial_state(&self) -> i64 {
            0
        }

        fn step(&self, state: &mut i64, args: &[SqliteValue]) -> Result<()> {
            *state += args[0].to_integer();
            Ok(())
        }

        fn finalize(&self, state: i64) -> Result<SqliteValue> {
            Ok(SqliteValue::Integer(state))
        }

        fn num_args(&self) -> i32 {
            1
        }

        fn name(&self) -> &str {
            "sum"
        }
    }

    #[test]
    fn test_aggregate_initial_state() {
        let agg = SumAgg;
        assert_eq!(agg.initial_state(), 0);
    }

    #[test]
    fn test_aggregate_step_and_finalize() {
        let agg = SumAgg;
        let mut state = agg.initial_state();

        agg.step(&mut state, &[SqliteValue::Integer(10)]).unwrap();
        agg.step(&mut state, &[SqliteValue::Integer(20)]).unwrap();
        agg.step(&mut state, &[SqliteValue::Integer(12)]).unwrap();

        let result = agg.finalize(state).unwrap();
        assert_eq!(result, SqliteValue::Integer(42));
    }

    #[test]
    fn test_aggregate_type_erasure_adapter() {
        let adapted: AggregateAdapter<SumAgg> = AggregateAdapter::new(SumAgg);
        let erased: Arc<dyn AggregateFunction<State = Box<dyn Any + Send>>> = Arc::new(adapted);

        let mut state = erased.initial_state();
        erased
            .step(&mut state, &[SqliteValue::Integer(10)])
            .unwrap();
        erased
            .step(&mut state, &[SqliteValue::Integer(32)])
            .unwrap();

        let result = erased.finalize(state).unwrap();
        assert_eq!(result, SqliteValue::Integer(42));

        // Verify we can clone the Arc (shared across threads).
        let e2 = Arc::clone(&erased);
        assert_eq!(e2.name(), "sum");
    }
}
