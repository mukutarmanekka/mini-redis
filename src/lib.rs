//! Mini Redis is a small, Redis-inspired in-memory key-value server.
//!
//! The project is intentionally implemented in small, reviewable stages. The
//! storage engine is independent of the TCP server and can be tested directly.

#![forbid(unsafe_code)]

pub mod storage;

/// Default TCP address used by the server.
pub const DEFAULT_BIND_ADDRESS: &str = "127.0.0.1:6379";
