//! MongoDB aggregation pipeline engine.

pub mod expr;
pub mod pipeline;

pub use expr::{eval, resolve_field, EvalCtx};
pub use pipeline::{
    run, run_with, run_with_variables, LookupResolver, PipelineContext,
};
