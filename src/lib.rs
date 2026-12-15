//! Mini Redis is a small, Redis-inspired in-memory key-value server.
//!
//! The storage engine is independent of networking. The TCP server shares it
//! between clients through Tokio's asynchronous read-write lock.

#![forbid(unsafe_code)]

pub mod server;
pub mod storage;

/// Default TCP address used by the server.
pub const DEFAULT_BIND_ADDRESS: &str = "127.0.0.1:6379";
