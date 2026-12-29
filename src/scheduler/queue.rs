//! Bounded global request queue with aging-based fairness (ADR-008).
//!
//! The queue is owned by the scheduler actor; nothing here touches locks or
//! performs I/O. Selection is a full scan with aging so a head-of-line entry
//! blocked by its session (or by a backend that does not fit) never freezes
//! the queue: unrelated requests further down can still be dispatched.

use std::collections::VecDeque;
use std::time::{Duration, Instant};

use crate::types::{QueuedRequest, RequestId, WaitReason};

/// Aging bonus: each second a request waits adds one effective priority
/// point. With bounded profile priorities (config validation keeps them
/// small), this guarantees starvation cannot persist beyond the priority
/// range.
const AGING_BONUS_PER_SECOND: i64 = 1;

/// Effective scheduling priority: configured priority plus aging bonus.
/// Higher wins; ties break by FIFO sequence number.
pub fn effective_priority(req: &QueuedRequest, now: Instant) -> i64 {
    let waited_secs = now
        .duration_since(req.submitted_at)
        .as_secs()
        .min(i64::MAX as u64) as i64;
    i64::from(req.priority) + waited_secs * AGING_BONUS_PER_SECOND
}

#[derive(Debug)]
pub struct QueueEntry {
    pub req: Box<QueuedRequest>,
    pub enqueued_at: Instant,
    pub reason: WaitReason,
    /// Monotonic sequence for deterministic FIFO tie-breaks.
    pub seq: u64,
}

/// Bounded FIFO-with-aging queue.
#[derive(Debug)]
pub struct Queue {
    max_queued: usize,
    entries: VecDeque<QueueEntry>,
    next_seq: u64,
}

impl Queue {
    pub fn new(max_queued: usize) -> Self {
        Self {
            max_queued,
            entries: VecDeque::new(),
            next_seq: 0,
        }
    }

    pub fn len(&self) -> usize {
        self.entries.len()
    }

    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    pub fn is_full(&self) -> bool {
        self.entries.len() >= self.max_queued
    }

    pub fn max_queued(&self) -> usize {
        self.max_queued
    }

    /// Enqueue; `false` when the queue is full (caller returns 429).
    pub fn push(&mut self, req: Box<QueuedRequest>, reason: WaitReason, now: Instant) -> bool {
        if self.is_full() {
            return false;
        }
        self.entries.push_back(QueueEntry {
            req,
            enqueued_at: now,
            reason,
            seq: self.next_seq,
        });
        self.next_seq += 1;
        true
    }

    /// Remove by request id. Returns the removed entry (if any).
    pub fn remove(&mut self, id: RequestId) -> Option<QueueEntry> {
        let pos = self.entries.iter().position(|e| e.req.id == id)?;
        self.entries.remove(pos)
    }

    /// ADR-028: remove and return every entry matching `pred`, preserving
    /// queue order among the removed entries. Used when a backend is
    /// suspended and its queued work must be failed (drop/redirect policy).
    pub fn extract_matching<F: FnMut(&QueueEntry) -> bool>(
        &mut self,
        mut pred: F,
    ) -> Vec<QueueEntry> {
        let mut doomed = Vec::new();
        let mut kept = VecDeque::with_capacity(self.entries.len());
        for e in self.entries.drain(..) {
            if pred(&e) {
                doomed.push(e);
            } else {
                kept.push_back(e);
            }
        }
        self.entries = kept;
        doomed
    }

    pub fn contains(&self, id: RequestId) -> bool {
        self.entries.iter().any(|e| e.req.id == id)
    }

    /// Select the best dispatch candidate under the constraints:
    /// - `session_allowed(session) -> bool`: false while the entry's session
    ///   already holds an assigned request (ordering guard);
    /// - `eligible(req) -> Option<BackendSel>`: the backend this entry could
    ///   use right now (None = not eligible). Pure predicate — no side
    ///   effects; the actor reserves the slot after selection.
    ///
    /// Aging: effective priority improves with wait time; ties break FIFO.
    /// Blocked/ineligible entries are skipped, not removed, so
    /// head-of-line blocking cannot occur. On success the chosen entry is
    /// removed from the queue and returned together with the selection.
    pub fn select<F, G>(
        &mut self,
        now: Instant,
        mut session_allowed: F,
        mut eligible: G,
    ) -> Option<(QueueEntry, BackendSel)>
    where
        F: FnMut(Option<&str>) -> bool,
        G: FnMut(&QueuedRequest) -> Option<BackendSel>,
    {
        let mut best: Option<(i64, u64, usize, BackendSel)> = None;
        for (idx, entry) in self.entries.iter().enumerate() {
            if !session_allowed(entry.req.session.as_deref()) {
                continue;
            }
            let Some(sel) = eligible(&entry.req) else {
                continue;
            };
            let eff = effective_priority(&entry.req, now);
            let better = best.as_ref().is_none_or(|(b_eff, b_seq, _, _)| {
                eff > *b_eff || (eff == *b_eff && entry.seq < *b_seq)
            });
            if better {
                best = Some((eff, entry.seq, idx, sel));
            }
        }
        let (_, _, idx, sel) = best?;
        let entry = self.entries.remove(idx)?;
        Some((entry, sel))
    }

    /// Number of queued entries for a session (pending-cap accounting).
    pub fn count_session(&self, session: &str) -> usize {
        self.entries
            .iter()
            .filter(|e| e.req.session.as_deref() == Some(session))
            .count()
    }

    /// Remove and return any entry (FIFO). Used by the shutdown drain.
    pub fn pop_any(&mut self) -> Option<QueueEntry> {
        self.entries.pop_front()
    }

    /// Mutable access to the most recently pushed entry (used to attach the
    /// event sender right after `push`).
    pub fn back_mut(&mut self) -> Option<&mut QueueEntry> {
        self.entries.back_mut()
    }

    /// Entries whose deadline has passed, in FIFO order. They are removed
    /// from the queue.
    pub fn expired(&mut self, now: Instant) -> Vec<QueueEntry> {
        let mut done = Vec::new();
        let mut kept = VecDeque::with_capacity(self.entries.len());
        while let Some(e) = self.entries.pop_front() {
            if e.req.deadline <= now {
                done.push(e);
            } else {
                kept.push_back(e);
            }
        }
        self.entries = kept;
        done
    }

    /// Entries that exceeded the *queue wait* limit (`queue_wait_timeout`,
    /// ADR-008) while still queued. Independent of the absolute request
    /// deadline handled by `expired()`: a request must not sit in the queue
    /// longer than the wait budget even when the total deadline is farther.
    pub fn expire_wait_timeout(&mut self, now: Instant, limit: Duration) -> Vec<QueueEntry> {
        let mut done = Vec::new();
        let mut kept = VecDeque::with_capacity(self.entries.len());
        while let Some(e) = self.entries.pop_front() {
            if now.duration_since(e.req.submitted_at) > limit {
                done.push(e);
            } else {
                kept.push_back(e);
            }
        }
        self.entries = kept;
        done
    }

    /// Snapshot of queue metadata for the dashboard (ids/profiles/labels).
    pub fn infos(&self, now: Instant) -> Vec<crate::types::QueueInfo> {
        self.entries
            .iter()
            .map(|e| crate::types::QueueInfo {
                request_id: e.req.id,
                profile: e.req.profile.clone(),
                session_label: e
                    .req
                    .session
                    .as_deref()
                    .map(crate::scheduler::affinity::redacted_label),
                age_ms: now.duration_since(e.enqueued_at).as_millis() as u64,
                reason: e.reason,
                time_left_ms: e.req.time_left().as_millis() as u64,
            })
            .collect()
    }

    /// Total queued wait of the oldest entry (diagnostics).
    pub fn oldest_wait(&self, now: Instant) -> Option<Duration> {
        self.entries
            .front()
            .map(|e| now.duration_since(e.enqueued_at))
    }
}

/// Backend selection result carried out of `Queue::select`.
#[derive(Debug, Clone)]
pub struct BackendSel {
    pub backend_id: String,
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    fn req(
        id: u64,
        priority: i32,
        session: Option<&str>,
        deadline_in: Duration,
    ) -> Box<QueuedRequest> {
        let now = Instant::now();
        Box::new(QueuedRequest {
            id,
            profile: "p".into(),
            session: session.map(String::from),
            submitted_at: now,
            deadline: now + deadline_in,
            stream: false,
            body: Arc::new(serde_json::json!({})),
            priority,
            avoid: Vec::new(),
            requires_vision: false,
            reply: None,
        })
    }

    #[test]
    fn extract_matching_removes_matches_in_order() {
        let mut q = Queue::new(64);
        for (i, priority) in [(1, 0), (2, 5), (3, 0), (4, 5)] {
            assert!(q.push(
                req(i, priority, None, Duration::from_secs(60)),
                WaitReason::NoCapacity,
                Instant::now()
            ));
        }
        // Fail everything with priority 5 (requests 2 and 4), FIFO order.
        let doomed = q.extract_matching(|e| e.req.priority == 5);
        let ids: Vec<u64> = doomed.iter().map(|e| e.req.id).collect();
        assert_eq!(ids, vec![2, 4]);
        assert_eq!(q.len(), 2);
        assert!(q.contains(1) && q.contains(3));
        // A predicate matching nothing leaves the queue untouched.
        let none = q.extract_matching(|_| false);
        assert!(none.is_empty());
        assert_eq!(q.len(), 2);
    }

    #[test]
    fn bounded_rejects_overflow() {
        let mut q = Queue::new(2);
        assert!(q.push(
            req(1, 0, None, Duration::from_secs(60)),
            WaitReason::NoCapacity,
            Instant::now()
        ));
        assert!(q.push(
            req(2, 0, None, Duration::from_secs(60)),
            WaitReason::NoCapacity,
            Instant::now()
        ));
        assert!(q.is_full());
        assert!(!q.push(
            req(3, 0, None, Duration::from_secs(60)),
            WaitReason::NoCapacity,
            Instant::now()
        ));
        assert_eq!(q.len(), 2);
    }

    #[test]
    fn select_respects_fifo_and_priority() {
        let mut q = Queue::new(8);
        let now = Instant::now();
        q.push(
            req(1, 0, None, Duration::from_secs(60)),
            WaitReason::NoCapacity,
            now,
        );
        q.push(
            req(2, 5, None, Duration::from_secs(60)),
            WaitReason::NoCapacity,
            now,
        );
        q.push(
            req(3, 0, None, Duration::from_secs(60)),
            WaitReason::NoCapacity,
            now,
        );
        // Same effective priority (no aging yet) -> FIFO would pick 1; but
        // priority 5 wins over 0.
        let (entry, sel) = q
            .select(
                now,
                |_| true,
                |_| {
                    Some(BackendSel {
                        backend_id: "b".into(),
                    })
                },
            )
            .unwrap();
        assert_eq!(entry.req.id, 2);
        assert_eq!(sel.backend_id, "b");
        assert_eq!(q.len(), 2);
    }

    #[test]
    fn select_tie_breaks_fifo() {
        let mut q = Queue::new(8);
        let now = Instant::now();
        q.push(
            req(10, 1, None, Duration::from_secs(60)),
            WaitReason::NoCapacity,
            now,
        );
        q.push(
            req(11, 1, None, Duration::from_secs(60)),
            WaitReason::NoCapacity,
            now,
        );
        let (entry, _) = q
            .select(
                now,
                |_| true,
                |_| {
                    Some(BackendSel {
                        backend_id: "b".into(),
                    })
                },
            )
            .unwrap();
        assert_eq!(entry.req.id, 10);
    }

    #[test]
    fn aging_overcomes_priority_gap() {
        let mut q = Queue::new(8);
        let t0 = Instant::now();
        // Low priority enqueued long ago; high priority just arrived.
        let mut old = req(1, 0, None, Duration::from_secs(3600));
        old.submitted_at = t0 - Duration::from_secs(100);
        q.push(old, WaitReason::NoCapacity, t0 - Duration::from_secs(100));
        let fresh = req(2, 5, None, Duration::from_secs(3600));
        q.push(fresh, WaitReason::NoCapacity, t0);
        // Old: 0 + 100 = 100. Fresh: 5 + 0 = 5. Old wins.
        let (entry, _) = q
            .select(
                t0,
                |_| true,
                |_| {
                    Some(BackendSel {
                        backend_id: "b".into(),
                    })
                },
            )
            .unwrap();
        assert_eq!(entry.req.id, 1);
    }

    #[test]
    fn select_skips_session_blocked_entries() {
        let mut q = Queue::new(8);
        let now = Instant::now();
        q.push(
            req(1, 9, Some("s1"), Duration::from_secs(60)),
            WaitReason::SessionBusy,
            now,
        );
        q.push(
            req(2, 0, None, Duration::from_secs(60)),
            WaitReason::NoCapacity,
            now,
        );
        // Session s1 is blocked; the unrelated request must still dispatch
        // (no head-of-line blocking).
        let (entry, _) = q
            .select(
                now,
                |s| s != Some("s1"),
                |_| {
                    Some(BackendSel {
                        backend_id: "b".into(),
                    })
                },
            )
            .unwrap();
        assert_eq!(entry.req.id, 2);
        assert!(q.contains(1));
    }

    #[test]
    fn expired_entries_are_removed_and_returned() {
        let mut q = Queue::new(8);
        let now = Instant::now();
        q.push(
            req(1, 0, None, Duration::from_millis(10)),
            WaitReason::NoCapacity,
            now - Duration::from_secs(1),
        );
        q.push(
            req(2, 0, None, Duration::from_secs(60)),
            WaitReason::NoCapacity,
            now,
        );
        let expired = q.expired(now + Duration::from_millis(20));
        assert_eq!(expired.len(), 1);
        assert_eq!(expired[0].req.id, 1);
        assert_eq!(q.len(), 1);
        assert!(q.contains(2));
    }

    #[test]
    fn remove_by_id() {
        let mut q = Queue::new(8);
        let now = Instant::now();
        q.push(
            req(7, 0, None, Duration::from_secs(60)),
            WaitReason::NoCapacity,
            now,
        );
        assert!(q.remove(7).is_some());
        assert!(q.remove(7).is_none());
        assert!(q.is_empty());
    }

    #[test]
    fn select_returns_none_when_nothing_eligible() {
        let mut q = Queue::new(8);
        let now = Instant::now();
        q.push(
            req(1, 0, None, Duration::from_secs(60)),
            WaitReason::NoCapacity,
            now,
        );
        assert!(q.select(now, |_| true, |_| None).is_none());
        // Entry must remain in the queue when nothing is eligible.
        assert_eq!(q.len(), 1);
    }

    #[test]
    fn concurrent_push_is_serialized_by_owner() {
        // The actor owns the queue; this documents that pushes happen from a
        // single task (compile-time guarantee via &mut). Sanity: count works.
        let mut q = Queue::new(100);
        let counter = Arc::new(AtomicUsize::new(0));
        for i in 0..50 {
            if q.push(
                req(i as u64, 0, None, Duration::from_secs(60)),
                WaitReason::NoCapacity,
                Instant::now(),
            ) {
                counter.fetch_add(1, Ordering::SeqCst);
            }
        }
        assert_eq!(counter.load(Ordering::SeqCst), 50);
    }
}
