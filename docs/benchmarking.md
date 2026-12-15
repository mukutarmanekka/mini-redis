# Benchmarking

Mini Redis uses Criterion to measure core in-memory storage operations. The benchmark covers point lookups at two store sizes, replacement writes, TTL assignment/inspection, and a cleanup sweep over live entries.

## Run the benchmark suite

```powershell
cargo bench --bench storage
```

Criterion writes detailed measurements and HTML reports under `target/criterion/`. Results depend on CPU, operating system, compiler version, and background system load. Compare runs on the same machine and toolchain; do not treat one local run as a universal throughput claim.

## Interpret the cases

- `store_lookup/get/*`: lookup cost at 1,000 and 10,000 entries.
- `store_lookup/exists/*`: existence-check cost at the same sizes.
- `store_set_replace`: repeated replacement of one key.
- `store_expire_and_ttl`: setting and reading a TTL.
- `store_purge_10000_live_entries`: cost of scanning a store with 10,000 non-expiring entries.

These are storage microbenchmarks, not end-to-end network throughput measurements. TCP concurrency and client latency require separate load-testing methodology and should not be inferred from these numbers.

## Quick-run baseline

A short local run in the Rust 1.85 Linux Docker container (10 samples per case, 1-second warm-up and measurement windows) produced these approximate point estimates:

| Benchmark | Approximate time |
| --- | ---: |
| GET, 1,000 entries | 25.6 ns |
| EXISTS, 1,000 entries | 25.3 ns |
| GET, 10,000 entries | 23.9 ns |
| EXISTS, 10,000 entries | 23.3 ns |
| SET replacement | 34.4 ns |
| EXPIRE + TTL | 149.8 ns |
| Purge 10,000 live entries | 10.0 microseconds |

This is a single short baseline run, not a performance guarantee. The lookup benchmarks are intentionally small in-memory operations; they exclude TCP, lock contention between clients, and operating-system scheduling. Re-run on the target machine before drawing comparisons or making performance claims.
