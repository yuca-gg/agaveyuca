//! What the client counts in each leader slot a builder owns, sent to that builder as a
//! `ClientSlotReport` [`REPORT_DELAY`] after the slot's end.
//!
//! A slot's report opens with the slot's first leader state and takes every count until the next
//! slot's opens, so what comes between two leader slots lands in the earlier one while it waits
//! to be sent, and in none after that; the transactions of the next window's run-up land in none.
//! The Block Engine packets sampled outside the forward window go in the next report opened.

use {
    jito_protos::proto::yuca_types::{ClientSlotReport, TxnSource},
    solana_clock::Slot,
    std::{
        collections::VecDeque,
        time::{Duration, Instant},
    },
};

/// A slot's report goes out this long after the slot's end.
pub const REPORT_DELAY: Duration = Duration::from_secs(1);
/// Reports waiting at once, the oldest dropped: a leader window is 4 slots.
const MAX_REPORTS: usize = 8;
/// Signatures a report lists.
const MAX_DROPPED_SIGS: usize = 32;
/// A dropped transaction is sampled when the first byte of its first signature is below this:
/// 1 in 64, the same ones at every validator.
const SAMPLE_BELOW: u8 = 4;

/// `ClientSlotReport::bundles_dropped`, by index.
pub const BUNDLE_NO_SESSION: usize = 0;
pub const BUNDLE_QUEUE_FULL: usize = 1;
pub const BUNDLE_MALFORMED: usize = 2;
/// `ClientSlotReport::batches`, by index. `kept_past_slot_end`, 5, stays 0: the BAM path answers
/// every batch of a slot at its end.
pub const BATCH_RECEIVED: usize = 0;
pub const BATCH_ACCEPTED: usize = 1;
pub const BATCH_SCHEDULED: usize = 2;
pub const BATCH_LANDED: usize = 3;
pub const BATCH_UNLANDED: usize = 4;
/// `ClientSlotReport::wait_us`, by index. The BAM scheduler does not tell the pipeline, a conflict
/// and a busy worker apart: their time is in `queued`.
pub const WAIT_QUEUED: usize = 1;
pub const WAIT_DOES_NOT_FIT: usize = 4;
pub const WAIT_NOT_READY: usize = 5;

/// One slot's report, and the session it goes to.
pub struct SlotReport {
    pub session: usize,
    /// The session's connection that owned the slot: the report goes on no other.
    pub generation: u64,
    slot_end: Instant,
    /// The last batch for the slot handed to the BAM path.
    last_arrival: Option<Instant>,
    pub report: ClientSlotReport,
}

impl SlotReport {
    /// A batch for the slot, its message arrived at `arrival`, went to the BAM path.
    pub fn accepted(&mut self, arrival: Instant) {
        self.report.batches[BATCH_ACCEPTED] += 1;
        self.last_arrival = self.last_arrival.max(Some(arrival));
    }
}

#[derive(Default)]
pub struct SlotReports {
    reports: VecDeque<SlotReport>,
    /// The highest slot a report was opened for.
    last: Option<Slot>,
    /// Sampled since the last report opened, for the next one: `held_outside_sampled` and
    /// `held_outside_sigs`.
    held_outside_sampled: u32,
    held_outside_sigs: Vec<Vec<u8>>,
}

impl SlotReports {
    /// A leader state named `slot`, owned by `session`, ending at `slot_end`.
    pub fn leader(&mut self, slot: Slot, session: usize, generation: u64, slot_end: Instant) {
        if let Some(report) = self.of(slot) {
            report.slot_end = slot_end;
            return;
        }
        // Slots come in order: one named again after its report went out gets no second report.
        if self.last.is_some_and(|last| last >= slot) {
            return;
        }
        self.last = Some(slot);
        if self.reports.len() == MAX_REPORTS {
            self.reports.pop_front();
        }
        self.reports.push_back(SlotReport {
            session,
            generation,
            slot_end,
            last_arrival: None,
            report: ClientSlotReport {
                slot,
                local_held: vec![0; 6],
                bundles_dropped: vec![0; 3],
                batches: vec![0; 6],
                wait_us: vec![0; 6],
                head_conflict: vec![0; 3],
                held_outside_sampled: std::mem::take(&mut self.held_outside_sampled),
                held_outside_sigs: std::mem::take(&mut self.held_outside_sigs),
                ..ClientSlotReport::default()
            },
        });
    }

    /// A Block Engine packet kept out because it came outside the forward window: sampled as
    /// [`local_held`] samples, for the next report opened, the first of the next window.
    pub fn held_outside(&mut self, signature: &[u8; 64]) {
        if signature[0] < SAMPLE_BELOW {
            self.held_outside_sampled = self.held_outside_sampled.saturating_add(1);
            if self.held_outside_sigs.len() < MAX_DROPPED_SIGS {
                self.held_outside_sigs.push(signature.to_vec());
            }
        }
    }

    /// The report of the last leader slot named, if it has not gone out.
    pub fn current(&mut self) -> Option<&mut ClientSlotReport> {
        self.reports.back_mut().map(|report| &mut report.report)
    }

    pub fn of(&mut self, slot: Slot) -> Option<&mut SlotReport> {
        self.reports
            .iter_mut()
            .find(|report| report.report.slot == slot)
    }

    /// The next report whose slot ended [`REPORT_DELAY`] before `now`, complete.
    pub fn due(&mut self, now: Instant) -> Option<SlotReport> {
        let front = self.reports.front()?;
        if now.saturating_duration_since(front.slot_end) < REPORT_DELAY {
            return None;
        }
        let mut report = self.reports.pop_front()?;
        report.report.last_ingress_lead_us = report
            .last_arrival
            .map_or(0, |arrival| signed_us(report.slot_end, arrival));
        Some(report)
    }
}

/// Counts a transaction the stock path keeps unpacked because the builder owns the block, and
/// samples its first signature.
pub fn local_held(report: &mut ClientSlotReport, source: TxnSource, signature: &[u8; 64]) {
    report.local_held[source as usize] += 1;
    if source == TxnSource::SourceBlockEngine {
        report.be_packets_rx += 1;
    }
    if signature[0] < SAMPLE_BELOW {
        report.dropped_sampled += 1;
        if report.dropped_sigs.len() < MAX_DROPPED_SIGS {
            report.dropped_sigs.push(signature.to_vec());
        }
    }
}

/// `end - at` in microseconds, negative if `at` is after, saturating.
fn signed_us(end: Instant, at: Instant) -> i32 {
    let clamp = |duration: Duration| i32::try_from(duration.as_micros()).unwrap_or(i32::MAX);
    match end.checked_duration_since(at) {
        Some(before) => clamp(before),
        None => -clamp(at.duration_since(end)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const MS: Duration = Duration::from_millis(1);

    #[test]
    fn a_report_is_due_a_second_after_its_slot_ends() {
        let start = Instant::now();
        let mut reports = SlotReports::default();
        assert!(reports.current().is_none());
        assert!(reports.due(start + REPORT_DELAY * 10).is_none());

        reports.leader(100, 1, 7, start + 100 * MS);
        // A later leader state of the slot moves its end, and opens nothing.
        reports.leader(100, 1, 7, start + 400 * MS);
        reports.of(100).unwrap().accepted(start + 300 * MS);
        reports.of(100).unwrap().accepted(start + 500 * MS);
        reports.of(100).unwrap().accepted(start + 450 * MS);
        reports.leader(101, 0, 8, start + 800 * MS);
        assert_eq!(reports.current().unwrap().slot, 101);

        assert!(reports.due(start + 400 * MS + REPORT_DELAY - MS).is_none());
        let report = reports.due(start + 400 * MS + REPORT_DELAY).unwrap();
        assert_eq!((report.session, report.generation), (1, 7));
        assert_eq!(report.report.slot, 100);
        assert_eq!(report.report.batches, [0, 3, 0, 0, 0, 0]);
        // The last batch came 100 ms after the slot's end.
        assert_eq!(report.report.last_ingress_lead_us, -100_000);
        assert!(reports.due(start + 400 * MS + REPORT_DELAY).is_none());

        // No batch: no lead. A slot whose report went out is not opened again.
        reports.leader(100, 1, 7, start + 400 * MS);
        let report = reports.due(start + 800 * MS + REPORT_DELAY).unwrap();
        assert_eq!(report.report.slot, 101);
        assert_eq!(report.report.last_ingress_lead_us, 0);
        assert!(reports.current().is_none());
        reports.leader(101, 0, 8, start + 800 * MS);
        assert!(reports.current().is_none());
    }

    /// Sampled 1 in 64, the first 32 listed, all of them in the next report opened and none in
    /// the one after.
    #[test]
    fn held_outside_sampled_for_the_next_report() {
        let start = Instant::now();
        let mut reports = SlotReports::default();
        reports.leader(3, 0, 0, start);
        for first in 0..=255u8 {
            let mut signature = [9u8; 64];
            signature[0] = first;
            reports.held_outside(&signature);
        }
        for _ in 0..40 {
            reports.held_outside(&[1u8; 64]);
        }
        assert_eq!(reports.current().unwrap().held_outside_sampled, 0);

        reports.leader(8, 0, 0, start);
        let report = reports.current().unwrap();
        assert_eq!(report.held_outside_sampled, 44);
        assert_eq!(report.held_outside_sigs.len(), MAX_DROPPED_SIGS);
        assert_eq!(report.held_outside_sigs[0][..2], [0, 9]);
        assert_eq!(report.held_outside_sigs[4], vec![1u8; 64]);
        reports.leader(9, 0, 0, start);
        let report = reports.current().unwrap();
        assert_eq!(report.held_outside_sampled, 0);
        assert!(report.held_outside_sigs.is_empty());
    }

    #[test]
    fn the_oldest_report_gives_way() {
        let start = Instant::now();
        let mut reports = SlotReports::default();
        for slot in 0..MAX_REPORTS as u64 + 1 {
            reports.leader(slot, 0, 0, start);
        }
        assert!(reports.of(0).is_none());
        assert_eq!(reports.due(start + REPORT_DELAY).unwrap().report.slot, 1);
    }

    #[test]
    fn local_held_by_source_and_one_in_64_sampled() {
        let start = Instant::now();
        let mut reports = SlotReports::default();
        reports.leader(5, 0, 0, start);
        let report = reports.current().unwrap();
        for first in 0..=255u8 {
            let mut signature = [9u8; 64];
            signature[0] = first;
            let source = if first % 2 == 0 {
                TxnSource::SourceBlockEngine
            } else {
                TxnSource::SourceQuic
            };
            local_held(report, source, &signature);
        }
        assert_eq!(report.local_held, [0, 128, 0, 0, 128, 0]);
        assert_eq!(report.be_packets_rx, 128);
        assert_eq!(report.dropped_sampled, 4);
        assert_eq!(report.dropped_sigs.len(), 4);
        assert!(
            report
                .dropped_sigs
                .iter()
                .all(|signature| signature.len() == 64 && signature[0] < 4)
        );

        // Past 32 listed, the count goes on.
        for _ in 0..40 {
            local_held(report, TxnSource::SourceQuic, &[0u8; 64]);
        }
        assert_eq!(report.dropped_sampled, 44);
        assert_eq!(report.dropped_sigs.len(), MAX_DROPPED_SIGS);
    }
}
