# Mini Redis

A lightweight, Redis-inspired in-memory key-value server built with **Rust** and **Tokio**. Mini Redis is a compact systems-programming project focused on the fundamentals behind a networked data store: TCP networking, asynchronous client handling, shared state, expiration, input validation, graceful shutdown, automated testing, and measurement.

[![Rust CI](https://github.com/mukutarmanekka/mini-redis/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/mukutarmanekka/mini-redis/actions/workflows/ci.yml)
![Rust](https://img.shields.io/badge/Rust-1.85%2B-orange?logo=rust)
![Edition](https://img.shields.io/badge/edition-2024-informational)
![Runtime](https://img.shields.io/badge/async-Tokio-blue)

> **Important:** Mini Redis is a learning implementation inspired by Redis. It uses a small custom text protocol and is **not compatible with the Redis Serialization Protocol (RESP)** or standard Redis clients.

---

## Contents

- [Overview](#overview)
- [Features](#features)
- [Architecture](#architecture)
- [Supported commands](#supported-commands)
- [Expiration semantics](#expiration-semantics)
- [Protocol and request handling](#protocol-and-request-handling)
- [Getting started](#getting-started)
- [Project structure](#project-structure)
- [Engineering decisions](#engineering-decisions)
- [Testing and code quality](#testing-and-code-quality)
- [Benchmarks](#benchmarks)
- [Current scope and limitations](#current-scope-and-limitations)
- [Contributing](#contributing)

## Overview

Mini Redis accepts TCP clients, parses one command per line, and executes operations against a shared in-memory store. The server uses Tokio to handle multiple connections concurrently, while the storage engine remains independent of the networking layer.

The project was developed in milestones, moving from the initial Rust project structure to a working storage engine, TCP server, graceful shutdown, TTL expiration, and engineering-quality improvements. The final repository includes **30 automated tests**, a Criterion benchmark suite, protocol and benchmarking documentation, and a GitHub Actions CI workflow.

## Features

- **In-memory key-value storage** using Rust's `HashMap`.
- **Asynchronous TCP server** built on Tokio, with a separate task for each connected client.
- **Shared state across clients** through `Arc<RwLock<Store>>`.
- **Redis-inspired commands:** `PING`, `SET`, `GET`, `DEL`, `EXISTS`, `EXPIRE`, and `TTL`.
- **Key expiration** using monotonic time, lazy expiry checks, and periodic cleanup.
- **Graceful shutdown** that stops accepting new clients, notifies active handlers, and waits for connection tasks to finish.
- **Defensive request handling** with a 64 KiB line limit, UTF-8 validation, and recoverable command errors.
- **Automated quality checks** for formatting, linting, tests, and benchmark compilation.
- **Storage microbenchmarks** using Criterion.

## Architecture

The storage engine is deliberately separated from the TCP layer. The server owns the networking and command lifecycle; the store owns key-value and expiration behavior.

```mermaid
flowchart TB
    A[Client A] --> L
    B[Client B] --> L
    C[Client N] --> L

    subgraph Server["Tokio TCP server"]
        L[TCP listener] --> T[One Tokio task per connection]
        T --> R[Bounded line reader]
        R --> P[Command parser]
        P --> E[Command executor]
        S[Periodic expiry cleanup]
        G[Shutdown signal and task draining]
    end

    E --> LOCK["Arc<RwLock<Store>>"]
    S --> LOCK
    LOCK --> H["HashMap<String, Entry>"]
    H --> V["Entry: value + optional expires_at"]
    G -. notifies .-> T
```

### Request lifecycle

1. The listener accepts a TCP connection and starts a Tokio task for it.
2. The connection handler reads a newline-terminated request, enforcing the configured size limit.
3. The parser validates the command and its arguments.
4. The command executor accesses the shared store and creates a one-line response.
5. The response is written to the client. The connection can then process another command.

Commands from one connection are handled in order. Different clients are handled concurrently and operate on the same store.

## Supported commands

Commands are case-insensitive. Keys are single whitespace-delimited tokens; values supplied to `SET` may contain spaces.

| Command | Example | Description | Response |
| --- | --- | --- | --- |
| `PING` | `PING` | Check that the server is responsive. | `PONG` |
| `SET` | `SET language Rust` | Insert a key or replace its value. | `OK` |
| `GET` | `GET language` | Retrieve a value. | Stored value, or `(nil)` |
| `DEL` | `DEL language` | Delete a key. | `1` if removed; otherwise `0` |
| `EXISTS` | `EXISTS language` | Check whether a live key exists. | `1` if present; otherwise `0` |
| `EXPIRE` | `EXPIRE session 60` | Set a non-negative, whole-second TTL. | `1` if updated; otherwise `0` |
| `TTL` | `TTL session` | Inspect the remaining TTL. | Remaining seconds, `-1`, or `-2` |

### Example session

```text
> PING
PONG

> SET greeting hello from Rust
OK

> GET greeting
hello from Rust

> EXPIRE greeting 30
1

> TTL greeting
29

> EXISTS greeting
1

> DEL greeting
1

> GET greeting
(nil)
```

The TTL shown in an example is time-dependent; the exact remaining value decreases while the key is stored.

## Expiration semantics

Each stored entry contains its value and an optional expiration deadline:

```rust
struct Entry {
    value: String,
    expires_at: Option<Instant>,
}
```

Expiration uses `std::time::Instant`, a monotonic clock, rather than wall-clock timestamps. This avoids changes to the system clock unexpectedly extending or shortening a key's lifetime.

| Situation | `TTL key` result |
| --- | ---: |
| Key does not exist or has expired | `-2` |
| Key exists without an expiry | `-1` |
| Key has an expiry | Remaining whole seconds |

Additional behavior:

- `SET` replaces the entry and clears any previous TTL.
- `EXPIRE key 0` makes a live key immediately expired.
- Negative, non-integer, and unsupported TTL durations are rejected.
- Expired keys are removed lazily when accessed.
- A background cleanup tick runs once per second to reclaim expired keys that are not accessed again.
- Remaining TTL is reported in whole seconds; a live key with less than one second remaining can report `0`.

## Protocol and request handling

Mini Redis uses a deliberately simple, newline-delimited UTF-8 text protocol:

- Each request is one line terminated by LF (CRLF is also accepted).
- Each response is one UTF-8 line terminated by LF.
- Multiple commands can be sent over the same TCP connection.
- Values can contain spaces, but cannot contain newlines. Empty values are not supported.
- The maximum request-line size is **65,536 bytes**, including the line ending.
- Invalid UTF-8 and oversized requests receive an `ERR` response. An oversized line is discarded through its newline so the connection can continue to be used.
- Invalid commands and arguments receive an `ERR` response without closing the connection.

This framing is intentionally smaller than RESP. Connecting with `redis-cli` or another standard Redis client is not supported.

More details and examples are available in [docs/protocol.md](docs/protocol.md).

## Getting started

### Requirements

- **Rust 1.85 or newer** (Rust 2024 edition).
- Cargo, installed with the Rust toolchain.

### Build and run

Clone the repository and start the server:

```bash
git clone https://github.com/mukutarmanekka/mini-redis.git
cd mini-redis
cargo run --release
```

By default, the server listens on **`127.0.0.1:6379`**. Press **Ctrl+C** to request graceful shutdown.

The default bind address is defined by `DEFAULT_BIND_ADDRESS` in `src/lib.rs`.

### Try it from PowerShell

With the server running in another terminal, open a PowerShell session:

```powershell
$client = [System.Net.Sockets.TcpClient]::new('127.0.0.1', 6379)
$stream = $client.GetStream()
$writer = [System.IO.StreamWriter]::new($stream)
$reader = [System.IO.StreamReader]::new($stream)
$writer.AutoFlush = $true

$writer.WriteLine('PING')
$reader.ReadLine()

$writer.WriteLine('SET greeting hello from Rust')
$reader.ReadLine()

$writer.WriteLine('GET greeting')
$reader.ReadLine()

$writer.WriteLine('EXPIRE greeting 30')
$reader.ReadLine()

$writer.WriteLine('TTL greeting')
$reader.ReadLine()

$client.Dispose()
```

Each `WriteLine` sends one command, and each `ReadLine` reads its response.

## Project structure

```text
mini-redis/
├── .github/
│   └── workflows/
│       └── ci.yml             # GitHub Actions quality pipeline
├── benches/
│   └── storage.rs             # Criterion storage benchmarks
├── docs/
│   ├── benchmarking.md        # Benchmark methodology and baseline
│   └── protocol.md            # Command and wire-protocol details
├── src/
│   ├── lib.rs                 # Library modules and default bind address
│   ├── main.rs                # Server startup and Ctrl+C handling
│   ├── server.rs              # TCP server, parser, execution, shutdown
│   └── storage.rs             # HashMap store and TTL behavior
├── tests/
│   └── server.rs              # TCP integration and concurrency tests
├── Cargo.toml
├── CONTRIBUTING.md
└── README.md
```

## Engineering decisions

### Ownership and shared state

The `Store` owns its `HashMap` and does not contain a synchronization primitive. The server wraps it in `Arc<RwLock<Store>>`:

- `Arc` gives connection tasks shared ownership of the same store.
- Tokio's `RwLock` provides asynchronous access coordination.
- Store operations that may remove expired entries take a write lock, because even a lookup can mutate the store through lazy expiration.

This keeps storage logic independently testable while making the synchronization boundary explicit in the server.

### Concurrent clients

The listener creates one Tokio task per accepted connection. A connection processes its own commands sequentially, while multiple connections make progress concurrently on the Tokio runtime. A multi-client integration test exercises 32 simultaneous clients and verifies that their values are visible through the shared store.

### Expiration and cleanup

The store checks an entry's deadline when it is accessed, so expired values are not returned even if the periodic cleanup has not run yet. The server's one-second cleanup tick reclaims expired entries that would otherwise remain allocated because no client requests them again.

### Graceful shutdown

The server's `run_with_shutdown` function accepts a shutdown future. When it completes, the server:

1. Stops accepting new TCP connections.
2. Sends a shutdown notification to active connection handlers.
3. Allows an in-flight command to finish its response.
4. Closes idle connections and drains the tracked connection tasks.

The executable connects this mechanism to Ctrl+C. Tokio's watch channel communicates the shutdown signal, and a `JoinSet` tracks the connection tasks.

### Bounded and recoverable input

The line reader enforces the 64 KiB limit while reading, rather than accepting an unbounded request and checking its size afterward. Malformed UTF-8, oversized lines, and invalid command arguments produce explicit errors. Where possible, the connection remains usable for the next request.

## Testing and code quality

The repository contains **30 automated tests** across storage behavior, command parsing, and TCP integration. They cover core commands, shared state, TTL edge cases, oversized and invalid UTF-8 requests, connection recovery, graceful shutdown, and concurrent clients.

Run the quality checks from the repository root:

```bash
# Verify formatting
cargo fmt --all -- --check

# Run Clippy with warnings treated as errors
cargo clippy --all-targets --all-features -- -D warnings

# Run the complete test suite
cargo test --all-targets --all-features

# Compile the benchmark targets
cargo bench --no-run
```

### Continuous integration

GitHub Actions runs the same core quality gates on pushes to `main` and pull requests targeting `main`:

1. Rust formatting check.
2. Clippy across all targets and features, with warnings denied.
3. Automated tests.
4. Benchmark compilation.

Workflow: [Rust CI](.github/workflows/ci.yml).

## Benchmarks

Criterion benchmarks measure selected in-memory operations at 1,000 and 10,000 entries, replacement writes, TTL assignment and inspection, and a cleanup scan over 10,000 live entries.

Run them with:

```bash
cargo bench --bench storage
```

A short local baseline run in a Rust 1.85 Linux Docker environment produced the following approximate point estimates:

| Benchmark | Approximate time |
| --- | ---: |
| GET, 1,000 entries | 25.6 ns |
| EXISTS, 1,000 entries | 25.3 ns |
| GET, 10,000 entries | 23.9 ns |
| EXISTS, 10,000 entries | 23.3 ns |
| SET replacement | 34.4 ns |
| EXPIRE + TTL | 149.8 ns |
| Purge 10,000 live entries | 10.0 µs |

These are **short local storage microbenchmarks**, not production performance claims or end-to-end TCP throughput measurements. They exclude network latency, operating-system scheduling, and contention between clients. Results vary by machine, compiler, and system load. See [docs/benchmarking.md](docs/benchmarking.md) for the benchmark cases and interpretation.

## Current scope and limitations

Mini Redis is intentionally focused on core server and storage concepts. The current implementation:

- Stores data in memory only; all data is lost when the process exits.
- Implements a custom line-based text protocol, not RESP.
- Supports string keys and string values only.
- Binds to loopback at `127.0.0.1:6379` by default.
- Does not implement persistence, authentication, TLS, transactions, pub/sub, replication, or Redis clustering.
- Uses a single shared in-memory store protected by an asynchronous lock; it is not a distributed database.

These are explicit scope boundaries, not claims of Redis feature compatibility.

## Contributing

Changes are developed on focused branches and merged through pull requests rather than pushed directly to `main`.

1. Start from an up-to-date `main`.
2. Create a focused branch such as `feat/`, `fix/`, `test/`, or `docs/`.
3. Make a small, descriptive commit.
4. Run formatting, linting, and tests.
5. Open a pull request against `main` and address review feedback.

See [CONTRIBUTING.md](CONTRIBUTING.md) for the repository workflow and required checks.

---

<p align="center">
  Built with Rust and Tokio.
</p>
