//! Bounded, lossless, ordered market data journal (opt-in delivery mode, ADR 0003).
//!
//! The journal records every ingested `Md` update and every session boundary in arrival order.
//! It composes a [`Conflator`] so the merged per-instrument state stays available, and it never
//! drops data: when the logical capacity is exhausted it fails fast with [`JournalOverflow`] and
//! rejects every later write.

use std::collections::VecDeque;
use std::num::NonZeroUsize;

use jiff::Timestamp;

use crate::conflation::{ConflatedQuote, Conflator};
use crate::error::JournalOverflow;
use crate::protocol::md::MarketDataMessage;
use crate::types::ProductId;

/// How market data updates are delivered to a consumer.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum DeliveryMode {
    /// Latest merged state per instrument; intermediate updates are coalesced (default).
    #[default]
    Conflated,
    /// Every update is retained in arrival order in a bounded [`Journal`].
    Journal {
        /// Logical maximum number of pending entries before the journal overflows.
        capacity: NonZeroUsize,
    },
}

/// Session lifecycle transition recorded in the journal.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SessionBoundaryKind {
    /// A WebSocket session became active (first connection or reconnect).
    Connected,
    /// The active WebSocket session was lost.
    Disconnected,
}

/// A journaled inbound `Md` update.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MarketDataEntry {
    /// Journal sequence: starts at `1`, contiguous across all entry kinds.
    pub sequence: u64,
    /// Local receive time supplied by the caller's injected clock.
    pub received_at: Timestamp,
    /// The update exactly as decoded.
    pub delta: MarketDataMessage,
    /// Merged instrument state after applying `delta`.
    pub state: ConflatedQuote,
}

/// A journaled session boundary (connect or disconnect).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SessionBoundary {
    /// Journal sequence: starts at `1`, contiguous across all entry kinds.
    pub sequence: u64,
    /// Local time of the transition supplied by the caller's injected clock.
    pub at: Timestamp,
    /// Transition kind.
    pub kind: SessionBoundaryKind,
}

/// One ordered journal entry.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum JournalEntry {
    /// An inbound `Md` update (boxed to keep the enum small).
    MarketData(Box<MarketDataEntry>),
    /// A session boundary.
    SessionBoundary(SessionBoundary),
}

impl JournalEntry {
    /// Returns the journal sequence of this entry.
    #[must_use]
    pub const fn sequence(&self) -> u64 {
        match self {
            Self::MarketData(entry) => entry.sequence,
            Self::SessionBoundary(boundary) => boundary.sequence,
        }
    }
}

/// Bounded, lossless, ordered journal of market data updates and session boundaries.
#[derive(Debug, Clone)]
pub struct Journal {
    conflator: Conflator,
    entries: VecDeque<JournalEntry>,
    capacity: NonZeroUsize,
    sequence: u64,
    high_watermark: usize,
    overflow: Option<JournalOverflow>,
}

impl Journal {
    /// Creates an empty journal with a logical `capacity` (no memory is reserved up front).
    #[must_use]
    pub fn new(capacity: NonZeroUsize) -> Self {
        Self {
            conflator: Conflator::new(),
            entries: VecDeque::new(),
            capacity,
            sequence: 0,
            high_watermark: 0,
            overflow: None,
        }
    }

    /// Merges `msg` into the retained state and records it as a [`JournalEntry::MarketData`].
    ///
    /// # Errors
    ///
    /// Returns [`JournalOverflow`] when the journal is full or already poisoned. A rejected
    /// update is not merged into the retained state.
    pub fn ingest(
        &mut self,
        msg: &MarketDataMessage,
        received_at: Timestamp,
    ) -> Result<&ConflatedQuote, JournalOverflow> {
        self.ensure_room(Some(&msg.instrument))?;
        let state = self.conflator.ingest(msg).clone();
        let sequence = self.next_sequence();
        self.push(JournalEntry::MarketData(Box::new(MarketDataEntry {
            sequence,
            received_at,
            delta: msg.clone(),
            state,
        })));
        Ok(self
            .conflator
            .get(&msg.instrument)
            .expect("instrument must exist after ingest"))
    }

    /// Records a [`JournalEntry::SessionBoundary`].
    ///
    /// # Errors
    ///
    /// Returns [`JournalOverflow`] (with `product: None`) when the journal is full or already
    /// poisoned.
    pub fn mark_session_boundary(
        &mut self,
        at: Timestamp,
        kind: SessionBoundaryKind,
    ) -> Result<(), JournalOverflow> {
        self.ensure_room(None)?;
        let sequence = self.next_sequence();
        self.push(JournalEntry::SessionBoundary(SessionBoundary {
            sequence,
            at,
            kind,
        }));
        Ok(())
    }

    /// Removes and returns up to `max_entries` pending entries in arrival order.
    pub fn drain(&mut self, max_entries: NonZeroUsize) -> Vec<JournalEntry> {
        let count = max_entries.get().min(self.entries.len());
        self.entries.drain(..count).collect()
    }

    /// Returns the composed [`Conflator`] holding the latest merged state per instrument.
    #[must_use]
    pub const fn conflator(&self) -> &Conflator {
        &self.conflator
    }

    /// Returns the number of pending entries.
    #[must_use]
    pub fn len(&self) -> usize {
        self.entries.len()
    }

    /// Returns `true` when no entries are pending.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// Returns the configured logical capacity.
    #[must_use]
    pub const fn capacity(&self) -> NonZeroUsize {
        self.capacity
    }

    /// Returns the highest number of simultaneously pending entries observed.
    #[must_use]
    pub const fn high_watermark(&self) -> usize {
        self.high_watermark
    }

    /// Returns the sequence of the last accepted entry (`0` when none was accepted).
    #[must_use]
    pub const fn sequence(&self) -> u64 {
        self.sequence
    }

    /// Returns the overflow that poisoned this journal, if any.
    #[must_use]
    pub const fn overflow(&self) -> Option<&JournalOverflow> {
        self.overflow.as_ref()
    }

    fn ensure_room(&mut self, product: Option<&ProductId>) -> Result<(), JournalOverflow> {
        if let Some(overflow) = &self.overflow {
            return Err(overflow.clone());
        }
        if self.entries.len() >= self.capacity.get() {
            let overflow = JournalOverflow {
                capacity: self.capacity.get(),
                last_accepted_sequence: self.sequence,
                product: product.cloned(),
            };
            self.overflow = Some(overflow.clone());
            return Err(overflow);
        }
        Ok(())
    }

    fn next_sequence(&mut self) -> u64 {
        // `u64` cannot realistically be exhausted; fail loudly instead of repeating a sequence.
        self.sequence = self
            .sequence
            .checked_add(1)
            .expect("journal sequence overflowed u64");
        self.sequence
    }

    fn push(&mut self, entry: JournalEntry) {
        self.entries.push_back(entry);
        self.high_watermark = self.high_watermark.max(self.entries.len());
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cap(n: usize) -> NonZeroUsize {
        NonZeroUsize::new(n).unwrap()
    }

    fn at(secs: i64) -> Timestamp {
        Timestamp::from_second(1_700_000_000 + secs).unwrap()
    }

    fn md(symbol: &str, secs: i64, market_data: &str) -> MarketDataMessage {
        MarketDataMessage::from_json(&format!(
            r#"{{"type":"Md","timestamp":{},"instrumentId":{{"symbol":"{symbol}","marketId":"ROFX"}},"marketData":{market_data}}}"#,
            1_700_000_000 + secs
        ))
        .unwrap()
    }

    fn bid(symbol: &str, secs: i64, price: &str) -> MarketDataMessage {
        md(
            symbol,
            secs,
            &format!(r#"{{"BI":[{{"price":"{price}","size":"1"}}]}}"#),
        )
    }

    #[test]
    fn accepts_exactly_capacity_entries_then_overflows_with_market_data_context() {
        let mut journal = Journal::new(cap(2));
        journal.ingest(&bid("SYNA", 0, "100"), at(0)).unwrap();
        journal.ingest(&bid("SYNA", 1, "101"), at(1)).unwrap();

        let err = journal.ingest(&bid("SYNB", 2, "50"), at(2)).unwrap_err();

        assert_eq!(
            err,
            JournalOverflow {
                capacity: 2,
                last_accepted_sequence: 2,
                product: Some(ProductId::rofx("SYNB").unwrap()),
            }
        );
        assert_eq!(
            err.to_string(),
            "journal capacity of 2 entries exhausted after sequence 2 (rejected market data \
             for SYNB:ROFX); drain the journal faster or increase its capacity"
        );
        assert_eq!(journal.overflow(), Some(&err));
        assert_eq!(journal.len(), 2);
    }

    #[test]
    fn rejected_update_is_not_merged_into_retained_state() {
        let mut journal = Journal::new(cap(1));
        journal.ingest(&bid("SYNA", 0, "100"), at(0)).unwrap();
        journal.ingest(&bid("SYNA", 1, "999"), at(1)).unwrap_err();

        let state = journal
            .conflator()
            .get(&ProductId::rofx("SYNA").unwrap())
            .unwrap();
        assert_eq!(state.best_bid().unwrap().price.to_string(), "100");
        assert_eq!(journal.conflator().total_ingested(), 1);
    }

    #[test]
    fn session_boundary_overflow_reports_no_product() {
        let mut journal = Journal::new(cap(1));
        journal
            .mark_session_boundary(at(0), SessionBoundaryKind::Connected)
            .unwrap();

        let err = journal
            .mark_session_boundary(at(1), SessionBoundaryKind::Disconnected)
            .unwrap_err();

        assert_eq!(err.product, None);
        assert_eq!(err.last_accepted_sequence, 1);
        assert!(err.to_string().contains("(rejected session boundary)"));
    }

    #[test]
    fn stays_poisoned_after_overflow_even_when_drained() {
        let mut journal = Journal::new(cap(1));
        journal.ingest(&bid("SYNA", 0, "100"), at(0)).unwrap();
        let first = journal.ingest(&bid("SYNB", 1, "50"), at(1)).unwrap_err();

        let drained = journal.drain(cap(10));
        assert_eq!(drained.len(), 1);
        assert!(journal.is_empty());

        assert_eq!(
            journal.ingest(&bid("SYNA", 2, "101"), at(2)).unwrap_err(),
            first
        );
        assert_eq!(
            journal
                .mark_session_boundary(at(3), SessionBoundaryKind::Connected)
                .unwrap_err(),
            first
        );
        assert!(journal.is_empty());
    }

    #[test]
    fn entries_accepted_before_overflow_drain_intact_and_in_order() {
        let mut journal = Journal::new(cap(3));
        let first = bid("SYNA", 0, "100");
        let second = md("SYNA", 1, r#"{"LA":{"price":"100.5","size":"2"}}"#);
        journal
            .mark_session_boundary(at(0), SessionBoundaryKind::Connected)
            .unwrap();
        journal.ingest(&first, at(1)).unwrap();
        journal.ingest(&second, at(2)).unwrap();
        journal.ingest(&bid("SYNA", 3, "1"), at(3)).unwrap_err();

        let drained = journal.drain(cap(10));

        assert_eq!(
            drained[0],
            JournalEntry::SessionBoundary(SessionBoundary {
                sequence: 1,
                at: at(0),
                kind: SessionBoundaryKind::Connected,
            })
        );
        match &drained[2] {
            JournalEntry::MarketData(entry) => {
                assert_eq!(entry.sequence, 3);
                assert_eq!(entry.received_at, at(2));
                assert_eq!(entry.delta, second);
                // The merged state keeps the bid from the earlier delta.
                assert_eq!(entry.state.best_bid().unwrap().price.to_string(), "100");
                assert_eq!(
                    entry.state.last.as_ref().unwrap().price.to_string(),
                    "100.5"
                );
            }
            other @ JournalEntry::SessionBoundary(_) => {
                panic!("expected market data, got {other:?}")
            }
        }
        assert_eq!(
            drained
                .iter()
                .map(JournalEntry::sequence)
                .collect::<Vec<_>>(),
            vec![1, 2, 3]
        );
    }

    #[test]
    fn drain_respects_max_entries_and_preserves_order() {
        let mut journal = Journal::new(cap(10));
        for i in 0..5 {
            journal
                .ingest(&bid("SYNA", i, &format!("{}", 100 + i)), at(i))
                .unwrap();
        }

        let first = journal.drain(cap(2));
        let rest = journal.drain(cap(10));

        assert_eq!(
            first.iter().map(JournalEntry::sequence).collect::<Vec<_>>(),
            vec![1, 2]
        );
        assert_eq!(
            rest.iter().map(JournalEntry::sequence).collect::<Vec<_>>(),
            vec![3, 4, 5]
        );
        assert!(journal.drain(cap(1)).is_empty());
    }

    #[test]
    fn draining_frees_capacity_and_tracks_high_watermark() {
        let mut journal = Journal::new(cap(2));
        journal.ingest(&bid("SYNA", 0, "100"), at(0)).unwrap();
        journal.ingest(&bid("SYNA", 1, "101"), at(1)).unwrap();
        journal.drain(cap(1));
        journal.ingest(&bid("SYNA", 2, "102"), at(2)).unwrap();

        assert_eq!(journal.len(), 2);
        assert_eq!(journal.high_watermark(), 2);
        assert_eq!(journal.sequence(), 3);
        assert_eq!(journal.overflow(), None);
    }

    #[test]
    fn boundaries_consume_capacity_and_sequence_starting_at_one() {
        let mut journal = Journal::new(cap(2));
        assert_eq!(journal.sequence(), 0);
        journal
            .mark_session_boundary(at(0), SessionBoundaryKind::Connected)
            .unwrap();
        let state_seq = journal
            .ingest(&bid("SYNA", 1, "100"), at(1))
            .unwrap()
            .sequence;

        // Journal sequence counts boundaries; the conflator sequence only counts `Md`.
        assert_eq!(journal.sequence(), 2);
        assert_eq!(state_seq, 1);
        assert!(journal
            .mark_session_boundary(at(2), SessionBoundaryKind::Disconnected)
            .is_err());
    }

    #[test]
    fn new_journal_is_empty_and_default_delivery_is_conflated() {
        let journal = Journal::new(cap(4));
        assert!(journal.is_empty());
        assert_eq!(journal.capacity(), cap(4));
        assert_eq!(journal.high_watermark(), 0);
        assert_eq!(DeliveryMode::default(), DeliveryMode::Conflated);
    }
}
