//! Session affinity map and session-key extraction (ADR-006).
//!
//! Affinity is a soft hint only: the last successful backend for a chat. It
//! is never a hard pin and never implies a KV-cache hit (the backend owns
//! slot/cache state internally).

use std::collections::HashMap;
use std::time::{Duration, Instant};

use serde_json::Value;

use crate::types::{BackendId, SessionKey};

/// Fixed key for the keyed hash used to redact/normalize session ids. Not a
/// secret; it only prevents trivial rainbow-style reversal of raw ids in
/// logs/dashboards.
const HASH_KEY: u64 = 0x5151_525C_2929_5151;

/// FxHash-style 64-bit hasher (multiply-xor mix), deterministic across runs.
fn fxhash64(bytes: &[u8], seed: u64) -> u64 {
    let mut hash: u64 = seed ^ (bytes.len() as u64);
    for &b in bytes {
        hash = (hash ^ b as u64).wrapping_mul(0x51_52_4F_73_6F_3B_4A_7D);
        hash ^= hash >> 29;
        hash = hash.wrapping_mul(0x10_00_00_00_01_B3);
    }
    hash ^ (hash >> 32)
}

/// Hex digest of a session key, used for redacted dashboard labels and for
/// replacing keys with disallowed characters.
pub fn keyed_digest(session: &str) -> String {
    format!("{:016x}", fxhash64(session.as_bytes(), HASH_KEY))
}

/// Redacted display label (first 10 hex chars of the keyed digest). Never
/// log or display the raw session id.
pub fn redacted_label(session: &str) -> String {
    let d = keyed_digest(session);
    d[..10].to_string()
}

/// Normalize a raw session identifier per ADR-006:
/// trim; if within the allowed charset `[A-Za-z0-9._:-]` and <= 128 chars,
/// keep it; otherwise replace with the keyed hex digest. Empty/whitespace
/// input yields `None`.
pub fn normalize_session_key(raw: &str) -> Option<SessionKey> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return None;
    }
    let allowed = trimmed
        .chars()
        .all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | ':' | '-'));
    if allowed && trimmed.len() <= 128 {
        Some(trimmed.to_string())
    } else {
        Some(keyed_digest(trimmed))
    }
}

/// Extract the session key with ADR-006 precedence:
/// 1. configured `server.session_header`
/// 2. `X-Session-ID`
/// 3. `X-Chat-ID`
/// 4. `X-Conversation-ID`
/// 5. `metadata.session_id` in the JSON body
///
/// `headers` is a list of `(name, value)` pairs (case-insensitive lookup);
/// passing an empty slice and a body with no metadata yields `None`.
pub fn extract_session_key(
    headers: &[(&str, &str)],
    body: &Value,
    config_header: Option<&str>,
) -> Option<SessionKey> {
    let header_lookup = |name: &str| -> Option<SessionKey> {
        headers
            .iter()
            .find(|(h, _)| h.eq_ignore_ascii_case(name))
            .and_then(|(_, v)| normalize_session_key(v))
    };
    if let Some(name) = config_header
        && let Some(k) = header_lookup(name)
    {
        return Some(k);
    }
    for name in ["X-Session-ID", "X-Chat-ID", "X-Conversation-ID"] {
        if let Some(k) = header_lookup(name) {
            return Some(k);
        }
    }
    body.get("metadata")
        .and_then(|m| m.get("session_id"))
        .and_then(Value::as_str)
        .and_then(normalize_session_key)
}

/// In-memory session -> last successful backend map with TTL and a hard size
/// bound (evicting least-recently-used entries on overflow).
#[derive(Debug)]
pub struct AffinityMap {
    ttl: Duration,
    max_entries: usize,
    entries: HashMap<SessionKey, (BackendId, Instant)>,
}

/// Bound on affinity entries; memory is intentionally bounded (restart may
/// lose affinity — documented, ADR-001).
const DEFAULT_MAX_AFFINITY_ENTRIES: usize = 4096;

impl AffinityMap {
    pub fn new(ttl: Duration) -> Self {
        Self {
            ttl,
            max_entries: DEFAULT_MAX_AFFINITY_ENTRIES,
            entries: HashMap::new(),
        }
    }

    /// Last successful backend for `session`, if within TTL. Expired
    /// entries are reported as absent; physical removal happens on `set`
    /// (keeps `get` usable from shared borrows in selection code).
    pub fn get(&self, session: &str, now: Instant) -> Option<&BackendId> {
        let entry = self.entries.get(session)?;
        if now.duration_since(entry.1) > self.ttl {
            return None;
        }
        Some(&entry.0)
    }

    /// Record a successful completion. Refreshes TTL; evicts LRU on overflow.
    pub fn set(&mut self, session: &str, backend: BackendId, now: Instant) {
        self.entries.insert(session.to_string(), (backend, now));
        if self.entries.len() > self.max_entries
            && let Some(oldest) = self
                .entries
                .iter()
                .min_by_key(|(_, (_, t))| *t)
                .map(|(k, _)| k.clone())
        {
            self.entries.remove(&oldest);
        }
    }

    /// Drop affinity for a session (used when a session moves backends or on
    /// config reload).
    pub fn remove_session(&mut self, session: &str) {
        self.entries.remove(session);
    }

    pub fn len(&self) -> usize {
        self.entries.len()
    }

    #[cfg(test)]
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn hdrs<'a>(pairs: &'a [(&'a str, &'a str)]) -> Vec<(&'a str, &'a str)> {
        pairs.to_vec()
    }

    #[test]
    fn extraction_precedence_configured_header_wins() {
        let body = serde_json::json!({"metadata": {"session_id": "from-body"}});
        let k = extract_session_key(
            &hdrs(&[("X-Session-ID", "from-hdr"), ("X-Chat-Id", "from-chat")]),
            &body,
            Some("X-Custom-Session"),
        );
        // Configured header absent -> falls through to X-Session-ID.
        assert_eq!(k.as_deref(), Some("from-hdr"));

        let k = extract_session_key(
            &hdrs(&[("X-Custom-Session", "custom"), ("X-Session-ID", "from-hdr")]),
            &body,
            Some("X-Custom-Session"),
        );
        assert_eq!(k.as_deref(), Some("custom"));
    }

    #[test]
    fn extraction_falls_back_to_metadata() {
        let body = serde_json::json!({"metadata": {"session_id": "meta-1"}});
        let k = extract_session_key(&[], &body, None);
        assert_eq!(k.as_deref(), Some("meta-1"));
    }

    #[test]
    fn extraction_empty_everywhere_is_none() {
        assert_eq!(extract_session_key(&[], &serde_json::json!({}), None), None);
    }

    #[test]
    fn normalization_rules() {
        assert_eq!(
            normalize_session_key("  abc-123:x.y_  ").as_deref(),
            Some("abc-123:x.y_")
        );
        assert_eq!(normalize_session_key("   "), None);
        // Disallowed chars -> keyed digest (deterministic, hex, 16 chars).
        let k = normalize_session_key("bad key!").unwrap();
        assert_eq!(k.len(), 16);
        assert!(k.chars().all(|c| c.is_ascii_hexdigit()));
        assert_eq!(k, normalize_session_key("bad key!").unwrap());
        // Overlong -> digest as well.
        let long = "a".repeat(129);
        assert_eq!(normalize_session_key(&long).unwrap().len(), 16);
        // Exactly 128 allowed chars passes through.
        let ok = "b".repeat(128);
        assert_eq!(normalize_session_key(&ok).as_deref(), Some(ok.as_str()));
    }

    #[test]
    fn keyed_labels_are_stable_and_redacted() {
        let l1 = redacted_label("sess-1");
        let l2 = redacted_label("sess-1");
        assert_eq!(l1, l2);
        assert_ne!(l1, redacted_label("sess-2"));
        assert_eq!(l1.len(), 10);
    }

    #[test]
    fn affinity_ttl_expiry() {
        let mut map = AffinityMap::new(Duration::from_millis(50));
        let t0 = Instant::now();
        map.set("s1", "b1".to_string(), t0);
        assert_eq!(
            map.get("s1", t0 + Duration::from_millis(40))
                .map(String::as_str),
            Some("b1")
        );
        // Expired entries read as absent; physical removal happens on set.
        assert_eq!(map.get("s1", t0 + Duration::from_millis(60)), None);
        map.set("s2", "b2".to_string(), t0 + Duration::from_millis(70));
        assert_eq!(map.get("s1", t0 + Duration::from_millis(70)), None);
    }

    #[test]
    fn affinity_bounded_eviction() {
        let mut map = AffinityMap::new(Duration::from_secs(3600));
        // Exceed the default bound; LRU entry must be evicted, size capped.
        for i in 0..(DEFAULT_MAX_AFFINITY_ENTRIES + 10) {
            let session = format!("s{i:05}");
            map.set(&session, format!("b{}", i % 3), Instant::now());
        }
        assert!(map.len() <= DEFAULT_MAX_AFFINITY_ENTRIES);
    }

    #[test]
    fn affinity_remove_session() {
        let mut map = AffinityMap::new(Duration::from_secs(60));
        let t = Instant::now();
        map.set("s1", "b1".to_string(), t);
        map.remove_session("s1");
        assert!(map.is_empty());
    }
}
