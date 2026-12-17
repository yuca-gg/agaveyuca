//! The builders' batches handed to the BAM path, by the slot they are for (`max_schedule_slot`),
//! against the slot's end as the leader state gives it, as the Firedancer client counts them.
//!
//! A slot is tracked from the first leader state that names it or the first batch for it, direct
//! mapped by slot, counted [`RETAIN`] after its end (after its first batch if no leader state
//! named it), and kept after that so a late batch is not counted as another slot. A batch came by
//! the end if its message arrived at or before the slot end.

use {
    solana_clock::Slot,
    std::time::{Duration, Instant},
};

/// Slots tracked at once.
const SLOTS: usize = 8;
/// A slot's ingress is counted this long after its end.
pub const RETAIN: Duration = Duration::from_secs(1);

#[derive(Clone, Copy)]
struct SlotIngress {
    slot: Slot,
    /// `None` while no leader state named the slot.
    slot_end: Option<Instant>,
    /// The first batch's message arrival.
    first: Option<Instant>,
    txns: u64,
    /// A builder owns the slot: from its first leader state, until a switch or a hand-back.
    owned: bool,
    /// Past its end: `healthy_*` counted if a builder owned it to there.
    ended: bool,
    /// `slot_*` counted: later batches only count their transactions.
    done: bool,
}

impl SlotIngress {
    fn new(slot: Slot) -> Self {
        Self {
            slot,
            slot_end: None,
            first: None,
            txns: 0,
            owned: false,
            ended: false,
            done: false,
        }
    }

    fn first_by_end(&self) -> Option<bool> {
        Some(self.first? <= self.slot_end?)
    }
}

/// Counted since the last report.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct IngressCounts {
    /// Leader slots no batch came for.
    pub slot_no_ingress: u64,
    /// Slots whose first batch came at or before their end.
    pub slot_first_before_end: u64,
    pub slot_first_after_end: u64,
    /// Slots batches came for that no leader state named.
    pub slot_unknown_end: u64,
    /// Transactions, by when their batch came against the end of its slot.
    pub txn_before_end: u64,
    pub txn_after_end: u64,
    pub txn_unknown_end: u64,
    /// Leader slots a builder owned to their end, with a batch by their end or not.
    pub healthy_slot_fresh: u64,
    pub healthy_slot_no_fresh: u64,
    /// Leader slots taken back from their builder, which sent no batch for them in time.
    pub healthy_slot_reclaimed: u64,
}

#[derive(Default)]
pub struct IngressTracker {
    slots: [Option<SlotIngress>; SLOTS],
    counts: IngressCounts,
}

impl IngressTracker {
    /// A leader state named `slot`, ending at `slot_end`, `owned` by a builder.
    pub fn leader(&mut self, slot: Slot, slot_end: Instant, owned: bool) {
        let entry = self.entry(slot);
        if !entry.done {
            entry.slot_end = Some(slot_end);
            entry.owned = owned;
        }
    }

    /// `slot` is no builder's from `now`: one that ended by then was owned to its end.
    pub fn disown(&mut self, slot: Slot, now: Instant) {
        if let Some(entry) = self.slots[slot as usize % SLOTS]
            .as_mut()
            .filter(|entry| entry.slot == slot && entry.slot_end.is_none_or(|end| now < end))
        {
            entry.owned = false;
        }
    }

    /// `slot` is taken back at `now` from its builder, which sent no batch for it: counted as
    /// reclaimed, not as owned to its end.
    pub fn reclaim(&mut self, slot: Slot, now: Instant) {
        self.disown(slot, now);
        self.counts.healthy_slot_reclaimed += 1;
    }

    /// A batch of `txns` for `slot`, its message arrived at `arrival`, went to the BAM path.
    pub fn batch(&mut self, slot: Slot, arrival: Instant, txns: u64) {
        let entry = *self.entry(slot);
        match entry.slot_end {
            None => self.counts.txn_unknown_end += txns,
            Some(end) if arrival <= end => self.counts.txn_before_end += txns,
            Some(_) => self.counts.txn_after_end += txns,
        }
        if entry.done {
            return;
        }
        let entry = self.entry(slot);
        entry.first.get_or_insert(arrival);
        entry.txns += txns;
    }

    /// Counts the slots that ended, and those [`RETAIN`] past.
    pub fn poll(&mut self, now: Instant) {
        for index in 0..SLOTS {
            let Some(entry) = self.slots[index].as_mut().filter(|entry| !entry.done) else {
                continue;
            };
            if let Some(end) = entry.slot_end.filter(|end| !entry.ended && now >= *end) {
                entry.ended = true;
                if entry.owned {
                    if entry.first.is_some_and(|first| first <= end) {
                        self.counts.healthy_slot_fresh += 1;
                    } else {
                        self.counts.healthy_slot_no_fresh += 1;
                    }
                }
            }
            if entry
                .slot_end
                .or(entry.first)
                .is_some_and(|from| now.saturating_duration_since(from) >= RETAIN)
            {
                self.finish(index);
            }
        }
    }

    /// When the first batch for the current leader `slot` came against its end.
    pub fn current(&self, slot: Option<Slot>) -> &'static str {
        let Some(entry) = slot
            .and_then(|slot| self.slots[slot as usize % SLOTS].filter(|entry| entry.slot == slot))
        else {
            return "none";
        };
        match (entry.first, entry.first_by_end()) {
            (None, _) => "none",
            (Some(_), None) => "unknown_end",
            (Some(_), Some(true)) => "before_end",
            (Some(_), Some(false)) => "after_end",
        }
    }

    /// The counts since the last call.
    pub fn take_counts(&mut self) -> IngressCounts {
        std::mem::take(&mut self.counts)
    }

    /// `slot`'s entry, counting the slot it replaces if it was not yet.
    fn entry(&mut self, slot: Slot) -> &mut SlotIngress {
        let index = slot as usize % SLOTS;
        if self.slots[index].is_some_and(|entry| entry.slot != slot) {
            self.finish(index);
            self.slots[index] = None;
        }
        self.slots[index].get_or_insert(SlotIngress::new(slot))
    }

    fn finish(&mut self, index: usize) {
        let Some(entry) = self.slots[index].as_mut().filter(|entry| !entry.done) else {
            return;
        };
        entry.done = true;
        let counts = &mut self.counts;
        match (entry.first, entry.first_by_end()) {
            (None, _) if entry.slot_end.is_some() => counts.slot_no_ingress += 1,
            (_, None) => counts.slot_unknown_end += 1,
            (_, Some(true)) => counts.slot_first_before_end += 1,
            (_, Some(false)) => counts.slot_first_after_end += 1,
        }
        // One line per leader slot: a slot only batches named logs nothing.
        let Some(end) = entry.slot_end else {
            return;
        };
        match entry.first {
            None => info!("yuca: slot {}: no builder transaction", entry.slot),
            Some(first) => info!(
                "yuca: slot {}: {} builder transactions, the first {} us from its end",
                entry.slot,
                entry.txns,
                signed_us(first, end)
            ),
        }
    }
}

/// `at - from` in microseconds, negative if `at` is before.
fn signed_us(at: Instant, from: Instant) -> i128 {
    match at.checked_duration_since(from) {
        Some(after) => after.as_micros() as i128,
        None => -(from.duration_since(at).as_micros() as i128),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const MS: Duration = Duration::from_millis(1);

    #[test]
    fn leader_slots_by_their_first_batch() {
        let start = Instant::now();
        let mut tracker = IngressTracker::default();
        // Slot 10: a batch before its end, one after. Slot 11: one after only. Slot 12: none.
        for slot in 10..13 {
            tracker.leader(slot, start + 400 * MS * (slot as u32 - 9), true);
        }
        tracker.batch(10, start + 100 * MS, 3);
        assert_eq!(tracker.current(Some(10)), "before_end");
        tracker.batch(10, start + 500 * MS, 2);
        tracker.batch(11, start + 900 * MS, 1);
        assert_eq!(tracker.current(Some(11)), "after_end");
        assert_eq!(tracker.current(Some(12)), "none");
        assert_eq!(tracker.current(None), "none");

        // Owned by a builder to their end: 10 had fresh work, 11 and 12 not.
        tracker.poll(start + 1200 * MS);
        // Counted a second after their end: 10 and 11, not yet 12.
        tracker.poll(start + 2100 * MS);
        let counts = tracker.take_counts();
        assert_eq!(
            counts,
            IngressCounts {
                slot_no_ingress: 0,
                slot_first_before_end: 1,
                slot_first_after_end: 1,
                slot_unknown_end: 0,
                txn_before_end: 3,
                txn_after_end: 3,
                txn_unknown_end: 0,
                healthy_slot_fresh: 1,
                healthy_slot_no_fresh: 2,
                healthy_slot_reclaimed: 0,
            }
        );
        tracker.poll(start + 2400 * MS);
        assert_eq!(tracker.take_counts().slot_no_ingress, 1);

        // Counted once: a late batch counts its transactions only.
        tracker.batch(10, start + 3000 * MS, 4);
        tracker.poll(start + 5000 * MS);
        assert_eq!(
            tracker.take_counts(),
            IngressCounts {
                txn_after_end: 4,
                ..IngressCounts::default()
            }
        );
    }

    #[test]
    fn slots_no_leader_state_named() {
        let start = Instant::now();
        let mut tracker = IngressTracker::default();
        tracker.batch(20, start, 5);
        assert_eq!(tracker.current(Some(20)), "unknown_end");
        // No end: counted a second after its first batch, no health counted.
        tracker.poll(start + 999 * MS);
        assert_eq!(
            tracker.take_counts(),
            IngressCounts {
                txn_unknown_end: 5,
                ..IngressCounts::default()
            }
        );
        tracker.poll(start + 1000 * MS);
        assert_eq!(
            tracker.take_counts(),
            IngressCounts {
                slot_unknown_end: 1,
                ..IngressCounts::default()
            }
        );
    }

    #[test]
    fn a_slot_replaced_in_its_entry_is_counted() {
        let start = Instant::now();
        let mut tracker = IngressTracker::default();
        tracker.leader(1, start + 400 * MS, true);
        // The same entry: slot 1 is counted at once, with no batch.
        tracker.leader(1 + SLOTS as Slot, start + 800 * MS, true);
        assert_eq!(tracker.take_counts().slot_no_ingress, 1);
        tracker.poll(start + 2000 * MS);
        assert_eq!(tracker.take_counts().slot_no_ingress, 1);
    }

    #[test]
    fn healthy_only_for_slots_a_builder_owned() {
        let start = Instant::now();
        let mut tracker = IngressTracker::default();
        // 30: the stock path's, a takeover waiting for it. 31: a switch mid-slot. 32: owned.
        tracker.leader(30, start + 400 * MS, false);
        tracker.leader(31, start + 800 * MS, true);
        tracker.batch(31, start + 500 * MS, 1);
        tracker.disown(31, start + 600 * MS);
        // A later state of the slot keeps it disowned, as the client gives it.
        tracker.leader(31, start + 800 * MS, false);
        tracker.leader(32, start + 1200 * MS, true);
        tracker.poll(start + 1200 * MS);
        let counts = tracker.take_counts();
        assert_eq!(
            (counts.healthy_slot_fresh, counts.healthy_slot_no_fresh),
            (0, 1)
        );

        // Disowned at its end, before the poll that counts it: owned to its end.
        tracker.leader(33, start + 1600 * MS, true);
        tracker.disown(33, start + 1600 * MS);
        tracker.poll(start + 1600 * MS);
        assert_eq!(tracker.take_counts().healthy_slot_no_fresh, 1);

        // Reclaimed with no batch: counted as such, not as owned to its end.
        tracker.leader(34, start + 2000 * MS, true);
        tracker.reclaim(34, start + 1640 * MS);
        tracker.poll(start + 2000 * MS);
        let counts = tracker.take_counts();
        assert_eq!(
            (
                counts.healthy_slot_fresh,
                counts.healthy_slot_no_fresh,
                counts.healthy_slot_reclaimed
            ),
            (0, 0, 1)
        );
    }
}
