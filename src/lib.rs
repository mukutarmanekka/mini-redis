//! Mini Redis is a small, Redis-inspired in-memory key-value server.
//!
//! The project is intentionally implemented in small, reviewable stages. The
//! public API will grow as the storage engine, protocol, and TCP server land.

#![forbid(unsafe_code)]

/// Default TCP address used by the server.
pub const DEFAULT_BIND_ADDRESS: &str = "127.0.0.1:6379";
