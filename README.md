# Mini Redis

A lightweight, Redis-inspired in-memory key-value server written in Rust. The project demonstrates ownership, data structures, asynchronous networking, concurrent clients, graceful shutdown, and key expiration in a compact codebase.

## Supported commands

| Command | Purpose | Response |
| --- | --- | --- |
| `PING` | Check that the server is responsive. | `PONG` |
| `SET key value` | Store or replace a value. Values may contain spaces. | `OK` |
| `GET key` | Retrieve a value. | Value or `(nil)` |
| `DEL key` | Delete a key. | `1` if removed, otherwise `0` |
| `EXISTS key` | Check whether a key exists. | `1` if present, otherwise `0` |
| `EXPIRE key seconds` | Set a non-negative whole-second time-to-live. | `1` if the key exists, otherwise `0` |
| `TTL key` | Read the remaining whole seconds. | Seconds, `-1` for no expiry, `-2` for missing/expired |

The protocol is deliberately small and is not wire-compatible with Redis. See [docs/protocol.md](docs/protocol.md) for framing and examples.

## Architecture

```text
              TCP clients
                   |
                   v
           Tokio TCP listener
                   |
            one task per client
                   |
                   v
             Line parser
                   |
                   v
          Command dispatcher
                   |
                   v
        Arc<RwLock<Store>>
          (HashMap key/value)
                   |
                   v
       Expiration metadata + cleanup
```

The storage module owns key-value and expiration semantics. The server shares it using Tokio's asynchronous `RwLock`. The server checks expiration on key access and runs a periodic cleanup pass once per second. Ctrl+C initiates graceful shutdown: the listener stops accepting clients, active handlers are notified, and connection tasks are drained.

## Design notes

- **Storage:** `HashMap<String, Entry>` keeps each value alongside optional expiration metadata based on monotonic `Instant` time.
- **Concurrency:** Tokio tasks serve clients concurrently; a shared async read-write lock protects the store.
- **Expiration:** `EXPIRE` assigns a TTL. `GET`, `EXISTS`, and `TTL` treat expired keys as missing; the periodic cleanup pass reclaims untouched expired entries.
- **Protocol:** newline-delimited UTF-8 text, intentionally simpler than Redis RESP, with a 64 KiB request-line limit.
- **Persistence:** data is in memory only and is lost when the process exits.

## Requirements

- Rust 1.85 or newer (2024 edition).
- Cargo.

## Build and test

```powershell
cargo fmt --all -- --check
cargo clippy --all-targets --all-features -- -D warnings
cargo test --all-targets --all-features
```

## Benchmarks

See [docs/benchmarking.md](docs/benchmarking.md) for the Criterion storage benchmark suite and how to run it.

## Run

```powershell
cargo run
```

The server listens on `127.0.0.1:6379` by default. Press Ctrl+C for graceful shutdown.

A quick manual check using PowerShell:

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
$writer.WriteLine('EXPIRE greeting 10')
$reader.ReadLine()
$writer.WriteLine('TTL greeting')
$reader.ReadLine()
$client.Dispose()
```

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md) for branch, commit, testing, and pull-request conventions. Changes are developed on feature branches and merged through pull requests; `main` is kept stable.
