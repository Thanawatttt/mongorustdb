//! Metrics, statistics and diagnostics for the Rust MongoDB engine.
//!
//! The crate is deliberately storage-agnostic: it owns atomic counters,
//! fixed-bucket histograms and the shape of the `serverStatus`, `dbStats` and
//! `collStats` reply documents. The storage and server layers feed it values;
//! nothing here knows how those values were produced.
//!
//! ```
//! use monitoring::{CounterRegistry, Histogram};
//!
//! let counters = CounterRegistry::new();
//! counters.add("documents.inserted", 3);
//! let latency = Histogram::duration_micros();
//! latency.observe_duration(std::time::Duration::from_micros(42));
//! assert_eq!(counters.get("documents.inserted"), 3);
//! assert_eq!(latency.snapshot().count, 1);
//! ```

pub mod counters;
pub mod histogram;
pub mod stats;

pub use counters::{Counter, CounterRegistry};
pub use histogram::{Histogram, HistogramSnapshot, Timer};
pub use stats::{
    coll_stats, db_stats, server_status, CollStatsInput, ConnectionSummary, DbStatsInput,
    MemorySummary, OpCounters, ServerStatusInput,
};
