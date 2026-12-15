//! A simple in-memory key-value store used by the Mini Redis server.
//!
//! This module deliberately owns no synchronization primitive. The TCP server
//! will share a [`Store`] between clients behind Tokio's async `RwLock`, keeping
//! storage semantics separate from networking and concurrency policy.

use std::collections::HashMap;

/// An in-memory mapping from UTF-8 string keys to UTF-8 string values.
#[derive(Debug, Default)]
pub struct Store {
    entries: HashMap<String, String>,
}

impl Store {
    /// Creates an empty store.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Inserts a key-value pair, replacing the value if the key already exists.
    pub fn set(&mut self, key: impl Into<String>, value: impl Into<String>) {
        self.entries.insert(key.into(), value.into());
    }

    /// Returns the value associated with `key`, if it exists.
    #[must_use]
    pub fn get(&self, key: &str) -> Option<&str> {
        self.entries.get(key).map(String::as_str)
    }

    /// Removes `key` and returns whether an entry was removed.
    pub fn delete(&mut self, key: &str) -> bool {
        self.entries.remove(key).is_some()
    }

    /// Returns whether `key` is present in the store.
    #[must_use]
    pub fn exists(&self, key: &str) -> bool {
        self.entries.contains_key(key)
    }

    /// Returns the number of entries currently held by the store.
    #[must_use]
    pub fn len(&self) -> usize {
        self.entries.len()
    }

    /// Returns `true` when the store contains no entries.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }
}

#[cfg(test)]
mod tests {
    use super::Store;

    #[test]
    fn new_store_is_empty() {
        let store = Store::new();

        assert!(store.is_empty());
        assert_eq!(store.len(), 0);
    }

    #[test]
    fn set_and_get_returns_the_stored_value() {
        let mut store = Store::new();
        store.set("language", "Rust");

        assert_eq!(store.get("language"), Some("Rust"));
        assert_eq!(store.len(), 1);
    }

    #[test]
    fn set_replaces_an_existing_value() {
        let mut store = Store::new();
        store.set("language", "C++");
        store.set("language", "Rust");

        assert_eq!(store.get("language"), Some("Rust"));
        assert_eq!(store.len(), 1);
    }

    #[test]
    fn get_returns_none_for_a_missing_key() {
        let store = Store::new();

        assert_eq!(store.get("missing"), None);
    }

    #[test]
    fn delete_removes_an_existing_key() {
        let mut store = Store::new();
        store.set("language", "Rust");

        assert!(store.delete("language"));
        assert!(!store.exists("language"));
        assert!(store.is_empty());
    }

    #[test]
    fn delete_returns_false_for_a_missing_key() {
        let mut store = Store::new();

        assert!(!store.delete("missing"));
    }

    #[test]
    fn exists_checks_key_presence() {
        let mut store = Store::new();
        store.set("language", "Rust");

        assert!(store.exists("language"));
        assert!(!store.exists("missing"));
    }
}
