//! A simple in-memory key-value store used by the Mini Redis server.
//!
//! The store owns no synchronization primitive. The TCP server shares it
//! between clients behind Tokio's asynchronous `RwLock`.

use std::collections::HashMap;
use std::time::{Duration, Instant};

#[derive(Debug)]
struct Entry {
    value: String,
    expires_at: Option<Instant>,
}

/// An in-memory mapping from UTF-8 string keys to values with optional expiry.
#[derive(Debug, Default)]
pub struct Store {
    entries: HashMap<String, Entry>,
}

impl Store {
    /// Creates an empty store.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Inserts a key-value pair, replacing any existing value and expiry.
    pub fn set(&mut self, key: impl Into<String>, value: impl Into<String>) {
        self.entries.insert(
            key.into(),
            Entry {
                value: value.into(),
                expires_at: None,
            },
        );
    }

    /// Returns the value associated with `key`, removing it first if expired.
    #[must_use]
    pub fn get(&mut self, key: &str) -> Option<&str> {
        self.remove_if_expired(key);
        self.entries.get(key).map(|entry| entry.value.as_str())
    }

    /// Removes `key` and returns whether a live entry was removed.
    pub fn delete(&mut self, key: &str) -> bool {
        self.remove_if_expired(key);
        self.entries.remove(key).is_some()
    }

    /// Returns whether `key` is present and has not expired.
    #[must_use]
    pub fn exists(&mut self, key: &str) -> bool {
        self.remove_if_expired(key);
        self.entries.contains_key(key)
    }

    /// Sets a key's time-to-live. Returns false if the key is missing or the deadline cannot be represented.
    ///
    /// A zero duration makes the key immediately expired. Expiration is checked
    /// lazily on access and by the server's periodic cleanup pass.
    pub fn expire(&mut self, key: &str, ttl: Duration) -> bool {
        self.remove_if_expired(key);
        let Some(entry) = self.entries.get_mut(key) else {
            return false;
        };
        let Some(expires_at) = Instant::now().checked_add(ttl) else {
            return false;
        };
        entry.expires_at = Some(expires_at);
        true
    }

    /// Returns the remaining whole seconds for a key's expiry.
    ///
    /// Returns `-2` when the key is missing or expired, and `-1` when it exists
    /// without an expiry. Values below one second are reported as zero.
    #[must_use]
    pub fn ttl(&mut self, key: &str) -> i64 {
        self.remove_if_expired(key);
        let Some(entry) = self.entries.get(key) else {
            return -2;
        };
        let Some(expires_at) = entry.expires_at else {
            return -1;
        };
        i64::try_from(
            expires_at
                .saturating_duration_since(Instant::now())
                .as_secs(),
        )
        .unwrap_or(i64::MAX)
    }

    /// Removes all expired entries and returns the number of removed keys.
    pub fn purge_expired(&mut self) -> usize {
        let now = Instant::now();
        let previous_len = self.entries.len();
        self.entries
            .retain(|_, entry| entry.expires_at.is_none_or(|expires_at| expires_at > now));
        previous_len - self.entries.len()
    }

    /// Returns the number of live entries currently held by the store.
    #[must_use]
    pub fn len(&mut self) -> usize {
        self.purge_expired();
        self.entries.len()
    }

    /// Returns `true` when the store contains no live entries.
    #[must_use]
    pub fn is_empty(&mut self) -> bool {
        self.purge_expired();
        self.entries.is_empty()
    }

    fn remove_if_expired(&mut self, key: &str) -> bool {
        let expired = self
            .entries
            .get(key)
            .and_then(|entry| entry.expires_at)
            .is_some_and(|expires_at| expires_at <= Instant::now());
        if expired {
            self.entries.remove(key);
        }
        expired
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::Store;

    #[test]
    fn new_store_is_empty() {
        let mut store = Store::new();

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
    fn set_replaces_an_existing_value_and_clears_its_expiry() {
        let mut store = Store::new();
        store.set("language", "C++");
        assert!(store.expire("language", Duration::from_millis(1)));
        store.set("language", "Rust");
        std::thread::sleep(Duration::from_millis(5));

        assert_eq!(store.get("language"), Some("Rust"));
        assert_eq!(store.ttl("language"), -1);
    }

    #[test]
    fn get_returns_none_for_a_missing_key() {
        let mut store = Store::new();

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

    #[test]
    fn expire_and_ttl_report_remaining_time() {
        let mut store = Store::new();
        store.set("session", "active");

        assert_eq!(store.ttl("session"), -1);
        assert!(store.expire("session", Duration::from_secs(5)));
        assert!((0..=5).contains(&store.ttl("session")));
    }

    #[test]
    fn ttl_distinguishes_missing_and_non_expiring_keys() {
        let mut store = Store::new();
        assert_eq!(store.ttl("missing"), -2);

        store.set("permanent", "value");
        assert_eq!(store.ttl("permanent"), -1);
    }

    #[test]
    fn expired_keys_are_removed_on_access() {
        let mut store = Store::new();
        store.set("temporary", "value");
        assert!(store.expire("temporary", Duration::from_millis(20)));
        std::thread::sleep(Duration::from_millis(30));

        assert_eq!(store.get("temporary"), None);
        assert_eq!(store.ttl("temporary"), -2);
        assert_eq!(store.len(), 0);
    }

    #[test]
    fn purge_expired_removes_stale_entries() {
        let mut store = Store::new();
        store.set("temporary", "value");
        store.set("permanent", "value");
        assert!(store.expire("temporary", Duration::from_millis(5)));
        std::thread::sleep(Duration::from_millis(10));

        assert_eq!(store.purge_expired(), 1);
        assert!(store.exists("permanent"));
        assert_eq!(store.len(), 1);
    }

    #[test]
    fn expire_returns_false_for_missing_keys() {
        let mut store = Store::new();

        assert!(!store.expire("missing", Duration::from_secs(1)));
    }

    #[test]
    fn expire_returns_false_for_unrepresentable_durations() {
        let mut store = Store::new();
        store.set("session", "active");

        assert!(!store.expire("session", Duration::from_secs(u64::MAX)));
        assert_eq!(store.ttl("session"), -1);
    }
}
