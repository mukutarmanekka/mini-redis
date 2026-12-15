use std::time::Duration;

use criterion::{BenchmarkId, Criterion, black_box, criterion_group, criterion_main};
use mini_redis::storage::Store;

fn benchmark_store(c: &mut Criterion) {
    let mut lookups = c.benchmark_group("store_lookup");

    for size in [1_000_usize, 10_000] {
        let mut store = Store::new();
        for index in 0..size {
            store.set(format!("key-{index}"), format!("value-{index}"));
        }
        let key = format!("key-{}", size / 2);

        lookups.bench_with_input(BenchmarkId::new("get", size), &size, |b, _| {
            b.iter(|| black_box(store.get(black_box(&key)).is_some()));
        });
        lookups.bench_with_input(BenchmarkId::new("exists", size), &size, |b, _| {
            b.iter(|| black_box(store.exists(black_box(&key))));
        });
    }

    lookups.finish();

    c.bench_function("store_set_replace", |b| {
        let mut store = Store::new();
        b.iter(|| store.set(black_box("benchmark"), black_box("value")));
    });

    c.bench_function("store_expire_and_ttl", |b| {
        let mut store = Store::new();
        store.set("session", "active");
        b.iter(|| {
            black_box(store.expire("session", Duration::from_secs(60)));
            black_box(store.ttl("session"));
        });
    });

    c.bench_function("store_purge_10000_live_entries", |b| {
        let mut store = Store::new();
        for index in 0..10_000 {
            store.set(format!("key-{index}"), "value");
        }
        b.iter(|| black_box(store.purge_expired()));
    });
}

criterion_group!(benches, benchmark_store);
criterion_main!(benches);
