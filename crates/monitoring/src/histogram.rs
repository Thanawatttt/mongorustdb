use crate::counters::u64_value;
use bson::{doc, Document, Value};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

/// A concurrent fixed-bucket histogram of unsigned samples.
///
/// Bucket bounds are inclusive. Values above the final bound are counted in
/// `overflow`. Bounds are sorted and de-duplicated at construction. Aggregate
/// fields and buckets are updated independently, so a concurrent snapshot is
/// an approximate point-in-time view rather than a transactional one.
#[derive(Debug)]
pub struct Histogram {
    bounds: Vec<u64>,
    buckets: Vec<AtomicU64>,
    overflow: AtomicU64,
    count: AtomicU64,
    sum: AtomicU64,
    min: AtomicU64,
    max: AtomicU64,
}

impl Histogram {
    pub fn new(mut bounds: Vec<u64>) -> Self {
        bounds.sort_unstable();
        bounds.dedup();
        Self {
            buckets: (0..bounds.len()).map(|_| AtomicU64::new(0)).collect(),
            bounds,
            overflow: AtomicU64::new(0),
            count: AtomicU64::new(0),
            sum: AtomicU64::new(0),
            min: AtomicU64::new(u64::MAX),
            max: AtomicU64::new(0),
        }
    }

    /// A histogram whose samples are durations in microseconds.
    pub fn duration_micros() -> Self {
        Self::new(vec![
            100,
            500,
            1_000,
            5_000,
            10_000,
            50_000,
            100_000,
            500_000,
            1_000_000,
            5_000_000,
        ])
    }

    pub fn observe(&self, value: u64) {
        let index = self.bounds.partition_point(|bound| *bound < value);
        if index == self.bounds.len() {
            saturating_add(&self.overflow, 1);
        } else {
            saturating_add(&self.buckets[index], 1);
        }
        saturating_add(&self.count, 1);
        saturating_add(&self.sum, value);
        self.min.fetch_min(value, Ordering::Relaxed);
        self.max.fetch_max(value, Ordering::Relaxed);
    }

    /// Observe a duration as whole microseconds, saturating if necessary.
    pub fn observe_duration(&self, duration: Duration) {
        self.observe(u64::try_from(duration.as_micros()).unwrap_or(u64::MAX));
    }

    pub fn timer(&self) -> Timer<'_> {
        Timer {
            histogram: self,
            started: Instant::now(),
            armed: true,
        }
    }

    pub fn snapshot(&self) -> HistogramSnapshot {
        let count = self.count.load(Ordering::Relaxed);
        HistogramSnapshot {
            bounds: self.bounds.clone(),
            buckets: self
                .buckets
                .iter()
                .map(|bucket| bucket.load(Ordering::Relaxed))
                .collect(),
            overflow: self.overflow.load(Ordering::Relaxed),
            count,
            sum: self.sum.load(Ordering::Relaxed),
            min: if count == 0 {
                0
            } else {
                self.min.load(Ordering::Relaxed)
            },
            max: if count == 0 {
                0
            } else {
                self.max.load(Ordering::Relaxed)
            },
        }
    }
}

fn saturating_add(counter: &AtomicU64, amount: u64) {
    let mut current = counter.load(Ordering::Relaxed);
    loop {
        let next = current.saturating_add(amount);
        match counter.compare_exchange_weak(
            current,
            next,
            Ordering::Relaxed,
            Ordering::Relaxed,
        ) {
            Ok(_) => return,
            Err(actual) => current = actual,
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct HistogramSnapshot {
    pub bounds: Vec<u64>,
    /// Non-cumulative counts corresponding one-to-one with `bounds`.
    pub buckets: Vec<u64>,
    pub overflow: u64,
    pub count: u64,
    pub sum: u64,
    pub min: u64,
    pub max: u64,
}

impl HistogramSnapshot {
    pub fn mean(&self) -> Option<f64> {
        (self.count != 0).then(|| self.sum as f64 / self.count as f64)
    }

    pub fn to_document(&self) -> Document {
        let buckets: Vec<Value> = self
            .bounds
            .iter()
            .zip(&self.buckets)
            .map(|(bound, count)| {
                Value::Document(doc! {
                    "upperBound" => u64_value(*bound),
                    "count" => u64_value(*count),
                })
            })
            .collect();
        doc! {
            "count" => u64_value(self.count),
            "sum" => u64_value(self.sum),
            "min" => u64_value(self.min),
            "max" => u64_value(self.max),
            "mean" => self.mean().map_or(Value::Null, Value::Double),
            "buckets" => buckets,
            "overflow" => u64_value(self.overflow),
        }
    }
}

/// An RAII timer which records elapsed microseconds when stopped or dropped.
#[derive(Debug)]
pub struct Timer<'a> {
    histogram: &'a Histogram,
    started: Instant,
    armed: bool,
}

impl Timer<'_> {
    pub fn elapsed(&self) -> Duration {
        self.started.elapsed()
    }

    /// Record the sample immediately and return the elapsed duration.
    pub fn stop(mut self) -> Duration {
        let elapsed = self.elapsed();
        self.histogram.observe_duration(elapsed);
        self.armed = false;
        elapsed
    }
}

impl Drop for Timer<'_> {
    fn drop(&mut self) {
        if self.armed {
            self.histogram.observe_duration(self.started.elapsed());
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;
    use std::thread;

    #[test]
    fn buckets_are_inclusive_and_aggregates_are_correct() {
        let histogram = Histogram::new(vec![10, 5, 10]);
        for value in [0, 5, 6, 10, 11, 100] {
            histogram.observe(value);
        }
        let snapshot = histogram.snapshot();
        assert_eq!(snapshot.bounds, [5, 10]);
        assert_eq!(snapshot.buckets, [2, 2]);
        assert_eq!(snapshot.overflow, 2);
        assert_eq!(snapshot.count, 6);
        assert_eq!(snapshot.sum, 132);
        assert_eq!(snapshot.min, 0);
        assert_eq!(snapshot.max, 100);
        assert_eq!(snapshot.mean(), Some(22.0));
    }

    #[test]
    fn empty_histogram_has_no_mean() {
        let snapshot = Histogram::new(Vec::new()).snapshot();
        assert_eq!(snapshot.count, 0);
        assert_eq!(snapshot.min, 0);
        assert_eq!(snapshot.max, 0);
        assert_eq!(snapshot.mean(), None);
        assert_eq!(snapshot.to_document().get("mean"), Some(&Value::Null));
    }

    #[test]
    fn durations_are_recorded_in_microseconds() {
        let histogram = Histogram::new(vec![1_000]);
        histogram.observe_duration(Duration::from_micros(250));
        histogram.observe_duration(Duration::from_micros(1_500));
        let snapshot = histogram.snapshot();
        assert_eq!(snapshot.buckets, [1]);
        assert_eq!(snapshot.overflow, 1);
        assert_eq!(snapshot.sum, 1_750);
    }

    #[test]
    fn timer_records_exactly_once_on_stop_or_drop() {
        let histogram = Histogram::duration_micros();
        histogram.timer().stop();
        drop(histogram.timer());
        assert_eq!(histogram.snapshot().count, 2);
    }

    #[test]
    fn histogram_bson_has_one_entry_per_bound() {
        let histogram = Histogram::new(vec![5, 10]);
        histogram.observe(7);
        let document = histogram.snapshot().to_document();
        let Value::Array(buckets) = document.get("buckets").unwrap() else {
            panic!("buckets must be an array");
        };
        assert_eq!(buckets.len(), 2);
        assert_eq!(document.get("count"), Some(&Value::Int64(1)));
    }

    #[test]
    fn concurrent_observations_are_not_lost() {
        let histogram = Arc::new(Histogram::new(vec![10]));
        let mut threads = Vec::new();
        for _ in 0..4 {
            let histogram = Arc::clone(&histogram);
            threads.push(thread::spawn(move || {
                for _ in 0..1_000 {
                    histogram.observe(5);
                }
            }));
        }
        for thread in threads {
            thread.join().unwrap();
        }
        let snapshot = histogram.snapshot();
        assert_eq!(snapshot.count, 4_000);
        assert_eq!(snapshot.buckets, [4_000]);
        assert_eq!(snapshot.sum, 20_000);
    }
}
