# Mini Redis

A lightweight, Redis-inspired in-memory key-value server written in Rust. The goal is to build a small systems project that makes networking, concurrency, ownership, and data-structure trade-offs easy to inspect and explain.

> **Status:** the storage engine and a line-oriented TCP server are implemented. Further work will improve lifecycle management, expiration, and operational polish.

## Goals

- Provide a simple TCP key-value server with a small command set.
- Keep the implementation understandable rather than attempting to reproduce all of Redis.
- Use safe Rust and Tokio for asynchronous networking and concurrent clients.
- Test observable behavior, including parsing, storage semantics, and client interactions.

## Supported commands

| Command | Purpose | Response |
| --- | --- | --- |
| `PING` | Check that the server is responsive. | `PONG` |
| `SET key value` | Store or replace a value. Values may contain spaces. | `OK` |
| `GET key` | Retrieve a value. | Value or `(nil)` |
| `DEL key` | Delete a key. | `1` if removed, otherwise `0` |
| `EXISTS key` | Check whether a key exists. | `1` if present, otherwise `0` |

See [docs/protocol.md](docs/protocol.md) for framing, examples, and error behavior. The protocol is intentionally small and is not wire-compatible with Redis.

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
```

The storage module owns only key-value semantics. The server module owns TCP connection handling and shares the store using Tokio's asynchronous `RwLock`. Read-only commands use a read lock; mutations use a write lock.

## Development roadmap

- [x] Project scaffold, Rust toolchain baseline, and CI checks.
- [x] In-memory storage engine with unit tests.
- [x] TCP server, command parser, and line-oriented request/response protocol.
- [x] Concurrent client connections sharing one store.
- [x] Graceful shutdown and connection lifecycle management.
- [ ] Key expiration (TTL) support.
- [ ] Benchmarks and final documentation.

The executable handles Ctrl+C by stopping the accept loop, notifying active clients, and waiting for connection tasks to close before exiting. An in-flight command is allowed to finish its response; idle connections are closed promptly.

## Requirements

- Rust 1.85 or newer (2024 edition).
- Cargo.

## Build and test

```powershell
cargo fmt --all -- --check
cargo clippy --all-targets --all-features -- -D warnings
cargo test --all-targets --all-features
```

## Run

```powershell
cargo run
```

The server listens on `127.0.0.1:6379` by default.

A quick manual check using PowerShell:

```powershell
$client = [System.Net.Sockets.TcpClient]::new('127.0.0.1', 6379)
$stream = $client.GetStream()
$writer = [System.IO.StreamWriter]::new($stream)
$reader = [System.IO.StreamReader]::new($stream)
$writer.AutoFlush = $true
$writer.WriteLine('PING')
$reader.ReadLine()
$client.Dispose()
```

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md) for branch, commit, testing, and pull-request conventions. Changes are developed on feature branches and merged through pull requests; `main` is kept stable.
