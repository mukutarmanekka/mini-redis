# Mini Redis

A lightweight, Redis-inspired in-memory key-value server written in Rust. The goal is to build a small systems project that makes networking, concurrency, ownership, and data-structure trade-offs easy to inspect and explain.

> **Status:** the in-memory storage engine is implemented. TCP networking, concurrent client handling, and expiration are being added through focused pull requests.

## Goals

- Provide a simple TCP key-value server with a small command set.
- Keep the implementation understandable rather than attempting to reproduce all of Redis.
- Use safe Rust and Tokio for asynchronous networking and concurrent clients.
- Test observable behavior, including parsing, storage semantics, and client interactions.

## Planned commands

| Command | Purpose |
| --- | --- |
| `PING` | Check that the server is responsive. |
| `SET key value` | Store or replace a value. |
| `GET key` | Retrieve a value. |
| `DEL key` | Delete a key. |
| `EXISTS key` | Check whether a key exists. |
| `EXPIRE key seconds` | Set a key's time-to-live. |
| `TTL key` | Inspect the remaining time-to-live. |

The command protocol will be deliberately small and documented. This project is Redis-inspired, not intended to be wire-compatible with Redis.

## Storage engine

The current storage layer is an in-memory `HashMap<String, String>` exposed through a small `Store` API. `SET` inserts or replaces a value, `GET` borrows the stored value, `DEL` removes a key, and `EXISTS` checks key presence. The store itself is intentionally single-owner; the upcoming server layer will apply shared async synchronization around it.

## Architecture (target)

```text
          TCP clients
               |
               v
        Tokio TCP listener
               |
               v
         Command parser
               |
               v
        Command dispatcher
               |
               v
       Shared in-memory store
          (key -> value)
               |
               v
       Expiration management
```

## Development roadmap

- [x] Project scaffold, Rust toolchain baseline, and CI checks.
- [x] In-memory storage engine (SET, GET, DEL, EXISTS) with unit tests.
- [ ] TCP server and request/response protocol.
- [ ] Concurrent client handling and graceful shutdown.
- [ ] Key expiration (TTL) support.
- [ ] Integration tests, benchmarks, and final documentation.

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

The server executable will be added with the TCP server implementation. At the current stage, the crate provides the storage library only.

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md) for branch, commit, testing, and pull-request conventions. Changes are developed on feature branches and merged through pull requests; `main` is kept stable.
