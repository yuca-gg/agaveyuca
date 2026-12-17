//! The leader state the Yuca session sends to its builder.
//!
//! The session calls [`YucaLeaderStateTracker::poll`] on every turn of its loop and sends what it
//! returns. A state exists only while this validator holds an incomplete leader bank that takes
//! atomic batches (`atomic_batches_enabled`) and is not vote-only, so the builder never sees an
//! Alpenglow optimistic parent, the bank it replaces on an `UpdateParent`, or a migration bank.
//!
//! Cadence, as in the Firedancer client: at once on a new slot and when the parent changes (the
//! parent's block id of slots 2..4 of a window shows up a few ms after the bank opens, when
//! broadcast sets it); otherwise at most every [`LEADER_STATE_INTERVAL`] and only when it changed.

use {
    crate::{
        banking_stage::decision_maker::{BufferedPacketsDecision, DecisionMaker},
        block_creation_loop::block_timeout,
    },
    agave_votor::slot_clock::SharedAlpenglowSlotClock,
    agave_votor_messages::{consensus_message::BlockId, migration::MigrationStatus},
    solana_clock::Slot,
    solana_metrics::datapoint_info,
    solana_poh::poh_recorder::SharedLeaderState,
    solana_runtime::{bank::Bank, leader_schedule_utils::first_of_consecutive_leader_slots},
    std::{
        sync::Arc,
        time::{Duration, Instant},
    },
};

/// Within a slot, a changed state goes out at most this often.
pub const LEADER_STATE_INTERVAL: Duration = Duration::from_millis(5);
/// A state whose slot ended longer ago than this is not sent.
pub const LEADER_STATE_GRACE: Duration = Duration::from_millis(10);
/// The builder drops a `LeaderState` whose `slot_remaining_ns` is above this. Under Alpenglow a
/// block ends relative to its window's ParentReady ([`block_timeout`]), so the window's last block
/// starts with up to its 4 slots left, 1.6 s, when the blocks before it ended early.
const MAX_SLOT_REMAINING: Duration = Duration::from_secs(2);
const METRICS_INTERVAL: Duration = Duration::from_secs(1);

/// The slot of the leader bank open now: the working bank until it is complete, atomic batches
/// on or not, vote-only or not, and a bank being replaced (Alpenglow sad handover). The stock
/// scheduler commits into it whenever it holds the block.
pub(crate) fn leader_bank_slot(shared_leader_state: &SharedLeaderState) -> Option<Slot> {
    let leader_state = shared_leader_state.load();
    match leader_state.working_bank() {
        Some(bank) => (!bank.is_complete()).then(|| bank.slot()),
        None => leader_state.bank_slot(),
    }
}

/// Where this validator stands against its next leader window, by what the stock path does with
/// the transactions it receives.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LeaderWindow {
    /// The stock path keeps nothing: the next window is further ahead than
    /// `HOLD_TRANSACTIONS_SLOT_OFFSET` (20) slots, or there is none.
    Outside,
    /// The run-up, where the stock path starts keeping what it receives (`ForwardAndHold`): from
    /// 20 slots before the window's first leader slot (by the Alpenglow slot clock, from the 19th
    /// slot before it) to the leader window.
    Ahead,
    /// The leader window, where the stock path consumes or holds: from a slot before its first
    /// leader slot to the end of its last. Under Tower the end waits for PoH to reset past the
    /// last slot.
    Leading,
}

pub(crate) fn leader_window(decision_maker: &DecisionMaker) -> LeaderWindow {
    match decision_maker.make_consume_or_forward_decision() {
        BufferedPacketsDecision::Consume(_) | BufferedPacketsDecision::Hold => {
            LeaderWindow::Leading
        }
        BufferedPacketsDecision::ForwardAndHold => LeaderWindow::Ahead,
        BufferedPacketsDecision::Forward => LeaderWindow::Outside,
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct YucaLeaderState {
    pub slot: Slot,
    /// Tick within the slot, never lower than a tick sent before for the same slot. 0 under
    /// Alpenglow, where PoH does not tick during the slot.
    pub tick: u32,
    pub slot_cu_budget_remaining: u32,
    /// Parent slot and block id; `None` until the parent's block id is known.
    pub parent: Option<(Slot, BlockId)>,
    /// When the leader stops taking batches for `slot`.
    pub slot_end: Instant,
}

impl YucaLeaderState {
    /// `slot_remaining_ns` for a `LeaderState` sent at `now`: 0 once the slot ended, at most 2 s.
    /// `None` if the slot ended more than [`LEADER_STATE_GRACE`] before `now`: drop the state.
    pub fn slot_remaining_ns(&self, now: Instant) -> Option<u64> {
        if now > self.slot_end + LEADER_STATE_GRACE {
            return None;
        }
        let remaining = self
            .slot_end
            .saturating_duration_since(now)
            .min(MAX_SLOT_REMAINING);
        // Fits: at most 2 s.
        Some(remaining.as_nanos() as u64)
    }
}

pub struct YucaLeaderStateTracker {
    shared_leader_state: SharedLeaderState,
    migration_status: Arc<MigrationStatus>,
    alpenglow_slot_clock: SharedAlpenglowSlotClock,
    /// Last state returned and when.
    last: Option<(YucaLeaderState, Instant)>,
    /// Tower: slot, PoH tick height and the slot end computed when that tick height was first seen.
    tower_tick: Option<(Slot, u64, Instant)>,
    /// Slot sent without a parent and when it was first sent.
    parent_wait: Option<(Slot, Instant)>,
    metrics: YucaLeaderStateMetrics,
}

impl YucaLeaderStateTracker {
    pub fn new(
        shared_leader_state: SharedLeaderState,
        migration_status: Arc<MigrationStatus>,
        alpenglow_slot_clock: SharedAlpenglowSlotClock,
    ) -> Self {
        Self {
            shared_leader_state,
            migration_status,
            alpenglow_slot_clock,
            last: None,
            tower_tick: None,
            parent_wait: None,
            metrics: YucaLeaderStateMetrics::default(),
        }
    }

    /// The state to send at `now`, if one is due.
    pub fn poll(&mut self, now: Instant) -> Option<YucaLeaderState> {
        self.metrics.maybe_report(now);

        let leader_state = self.shared_leader_state.load();
        let bank = leader_state.working_bank()?;
        if bank.is_complete() {
            return None;
        }
        if !leader_state.atomic_batches_enabled() {
            self.metrics.atomic_off_polls += 1;
            return None;
        }
        if bank.vote_only_bank() {
            self.metrics.vote_only_polls += 1;
            return None;
        }

        let slot = bank.slot();
        let alpenglow = self.migration_status.is_alpenglow_enabled();
        let slot_end = if alpenglow {
            // The block creation loop stops recording at `block_timer + block_timeout`, and the
            // clock carries the window's `block_timer`. The window can start past its first slot.
            let Some(clock) = self.alpenglow_slot_clock.load().filter(|clock| {
                clock.slot <= slot
                    && first_of_consecutive_leader_slots(clock.slot)
                        == first_of_consecutive_leader_slots(slot)
            }) else {
                self.metrics.clock_mismatch_polls += 1;
                return None;
            };
            clock.started_at + block_timeout(bank, slot)
        } else {
            self.tower_slot_end(bank, leader_state.tick_height(), now)
        };

        let parent = bank.parent_block_id().map(|id| (bank.parent_slot(), id));
        let last = self.last.filter(|(state, _)| state.slot == slot);
        let urgent = last.is_none_or(|(state, _)| state.parent != parent);
        if let Some((_, sent_at)) = last
            && !urgent
            && now < sent_at + LEADER_STATE_INTERVAL
        {
            return None;
        }
        if now > slot_end + LEADER_STATE_GRACE {
            self.metrics.expired_polls += 1;
            return None;
        }

        let mut tick = if alpenglow {
            0
        } else {
            let ticks_per_slot = bank.ticks_per_slot();
            let slot_first_tick = bank.max_tick_height().saturating_sub(ticks_per_slot);
            leader_state
                .tick_height()
                .saturating_sub(slot_first_tick)
                .min(ticks_per_slot)
        };
        if let Some((state, _)) = last {
            tick = tick.max(u64::from(state.tick));
        }
        // A poisoned cost tracker means a worker panicked; send nothing.
        let cost_tracker = bank.read_cost_tracker().ok()?;
        let cu_remaining = cost_tracker
            .block_cost_limit()
            .saturating_sub(cost_tracker.block_cost());
        drop(cost_tracker);

        let state = YucaLeaderState {
            slot,
            tick: u32::try_from(tick).unwrap_or(u32::MAX),
            slot_cu_budget_remaining: u32::try_from(cu_remaining).unwrap_or(u32::MAX),
            parent,
            slot_end,
        };
        if !urgent && last.is_some_and(|(last, _)| last == state) {
            return None;
        }

        self.track_parent_wait(slot, parent.is_some(), now);
        self.metrics.sent += 1;
        self.last = Some((state, now));
        Some(state)
    }

    /// Tower ends the slot at its last PoH tick, at most a slot's ticks away. The slot end is taken
    /// when a tick height is first seen, so it does not drift by the time the tick has already run.
    fn tower_slot_end(&mut self, bank: &Bank, tick_height: u64, now: Instant) -> Instant {
        let slot = bank.slot();
        if let Some((tick_slot, tick_seen, slot_end)) = self.tower_tick
            && tick_slot == slot
            && tick_seen == tick_height
        {
            return slot_end;
        }
        let ticks_per_slot = bank.ticks_per_slot().max(1);
        let tick_ns =
            u64::try_from(bank.ns_per_slot / u128::from(ticks_per_slot)).unwrap_or(u64::MAX);
        let remaining_ticks = bank
            .max_tick_height()
            .saturating_sub(tick_height)
            .min(ticks_per_slot);
        let remaining = Duration::from_nanos(remaining_ticks.saturating_mul(tick_ns));
        let slot_end = now + remaining.min(MAX_SLOT_REMAINING);
        self.tower_tick = Some((slot, tick_height, slot_end));
        slot_end
    }

    fn track_parent_wait(&mut self, slot: Slot, has_parent: bool, now: Instant) {
        match self.parent_wait {
            Some((wait_slot, since)) if wait_slot == slot => {
                if has_parent {
                    let waited_us = now.saturating_duration_since(since).as_micros() as u64;
                    self.metrics.parent_late_resolved += 1;
                    self.metrics.parent_late_us_sum += waited_us;
                    self.metrics.parent_late_us_max =
                        self.metrics.parent_late_us_max.max(waited_us);
                    self.parent_wait = None;
                }
            }
            wait => {
                if wait.is_some() {
                    // The previous slot never got its parent.
                    self.metrics.parent_never += 1;
                }
                self.parent_wait = None;
                if !has_parent {
                    self.metrics.parent_late += 1;
                    self.parent_wait = Some((slot, now));
                }
            }
        }
    }
}

#[derive(Default)]
struct YucaLeaderStateMetrics {
    last_report: Option<Instant>,
    sent: u64,
    atomic_off_polls: u64,
    vote_only_polls: u64,
    clock_mismatch_polls: u64,
    expired_polls: u64,
    /// Slots whose first state went out without a parent.
    parent_late: u64,
    /// Of those, the ones whose parent showed up, and how long after the first state.
    parent_late_resolved: u64,
    parent_late_us_sum: u64,
    parent_late_us_max: u64,
    /// Slots left without a parent when the next slot started.
    parent_never: u64,
}

impl YucaLeaderStateMetrics {
    fn maybe_report(&mut self, now: Instant) {
        let Some(last_report) = self.last_report else {
            self.last_report = Some(now);
            return;
        };
        if now.saturating_duration_since(last_report) < METRICS_INTERVAL {
            return;
        }
        datapoint_info!(
            "yuca_leader_state",
            ("sent", self.sent, i64),
            ("atomic_off_polls", self.atomic_off_polls, i64),
            ("vote_only_polls", self.vote_only_polls, i64),
            ("clock_mismatch_polls", self.clock_mismatch_polls, i64),
            ("expired_polls", self.expired_polls, i64),
            ("parent_late", self.parent_late, i64),
            ("parent_late_resolved", self.parent_late_resolved, i64),
            ("parent_late_us_sum", self.parent_late_us_sum, i64),
            ("parent_late_us_max", self.parent_late_us_max, i64),
            ("parent_never", self.parent_never, i64),
        );
        *self = Self {
            last_report: Some(now),
            ..Self::default()
        };
    }
}

#[cfg(test)]
mod tests {
    use {
        super::*,
        solana_hash::Hash,
        solana_leader_schedule::SlotLeader,
        solana_ledger::genesis_utils::create_genesis_config,
        solana_poh::poh_recorder::LeaderState,
        solana_runtime::{bank::NewBankOptions, bank_forks::BankForks},
        std::sync::RwLock,
    };

    struct Setup {
        shared: SharedLeaderState,
        tracker: YucaLeaderStateTracker,
        clock: SharedAlpenglowSlotClock,
        root: Arc<Bank>,
        // The program cache of the banks needs the fork graph alive.
        _bank_forks: Arc<RwLock<BankForks>>,
    }

    fn setup(alpenglow: bool) -> Setup {
        let genesis = create_genesis_config(10_000);
        let (root, bank_forks) = Bank::new_with_bank_forks_for_tests(&genesis.genesis_config);
        let shared = SharedLeaderState::new(0, None, None);
        let clock = SharedAlpenglowSlotClock::default();
        let migration_status = if alpenglow {
            MigrationStatus::post_migration_status()
        } else {
            MigrationStatus::default()
        };
        let tracker =
            YucaLeaderStateTracker::new(shared.clone(), Arc::new(migration_status), clock.clone());
        Setup {
            shared,
            tracker,
            clock,
            root,
            _bank_forks: bank_forks,
        }
    }

    fn child(parent: &Arc<Bank>, slot: Slot) -> Arc<Bank> {
        Arc::new(Bank::new_from_parent(
            parent.clone(),
            SlotLeader::new_unique(),
            slot,
        ))
    }

    fn set_working_bank(shared: &mut SharedLeaderState, bank: &Arc<Bank>, tick_height: u64) {
        set_working_bank_atomic(shared, bank, tick_height, true);
    }

    fn set_working_bank_atomic(
        shared: &mut SharedLeaderState,
        bank: &Arc<Bank>,
        tick_height: u64,
        atomic_batches_enabled: bool,
    ) {
        shared.store(Arc::new(LeaderState::new_with_atomic_batches_enabled(
            Some(bank.clone()),
            tick_height,
            None,
            None,
            atomic_batches_enabled,
        )));
    }

    fn tick_duration(bank: &Bank) -> Duration {
        Duration::from_nanos((bank.ns_per_slot / u128::from(bank.ticks_per_slot())) as u64)
    }

    #[test]
    fn test_tower_state_and_cadence() {
        let Setup {
            mut shared,
            mut tracker,
            root,
            _bank_forks,
            ..
        } = setup(false);
        let parent_id = BlockId::from(Hash::new_unique());
        root.set_block_id(Some(parent_id));
        let bank = child(&root, 1);
        let ticks_per_slot = bank.ticks_per_slot();
        let first_tick = bank.max_tick_height() - ticks_per_slot;
        let tick = tick_duration(&bank);
        let t0 = Instant::now();

        assert_eq!(tracker.poll(t0), None, "no working bank");

        set_working_bank(&mut shared, &bank, first_tick + 10);
        let state = tracker.poll(t0).unwrap();
        let slot_end = t0 + tick * (ticks_per_slot as u32 - 10);
        assert_eq!(
            state,
            YucaLeaderState {
                slot: 1,
                tick: 10,
                slot_cu_budget_remaining: bank.read_cost_tracker().unwrap().block_cost_limit()
                    as u32,
                parent: Some((0, parent_id)),
                slot_end,
            }
        );
        assert_eq!(
            state.slot_remaining_ns(t0),
            Some((slot_end - t0).as_nanos() as u64)
        );

        // A new tick within the interval waits; the slot end keeps its first observation.
        let t1 = t0 + Duration::from_millis(2);
        shared.increment_tick_height();
        assert_eq!(tracker.poll(t1), None);
        let t2 = t0 + LEADER_STATE_INTERVAL;
        let state = tracker.poll(t2).unwrap();
        assert_eq!(state.tick, 11);
        assert_eq!(state.slot_end, t1 + tick * (ticks_per_slot as u32 - 11));

        // Nothing changed: nothing sent, even past the interval.
        assert_eq!(tracker.poll(t2 + LEADER_STATE_INTERVAL * 3), None);

        // The tick never goes back within the slot.
        let t3 = t2 + LEADER_STATE_INTERVAL;
        set_working_bank(&mut shared, &bank, first_tick + 5);
        let state = tracker.poll(t3).unwrap();
        assert_eq!(state.tick, 11);

        // A new slot goes out at once.
        let next = child(&bank, 2);
        bank.set_block_id(Some(BlockId::from(Hash::new_unique())));
        set_working_bank(&mut shared, &next, next.max_tick_height() - ticks_per_slot);
        let state = tracker.poll(t3 + Duration::from_micros(1)).unwrap();
        assert_eq!((state.slot, state.tick), (2, 0));

        // A complete bank has no state.
        while !next.is_complete() {
            next.register_default_tick_for_test();
        }
        assert_eq!(tracker.poll(t3 + Duration::from_secs(1)), None);
    }

    #[test]
    fn test_tower_slot_end_at_most_a_slot() {
        let Setup {
            mut shared,
            mut tracker,
            root,
            _bank_forks,
            ..
        } = setup(false);
        let bank = child(&root, 1);
        let ticks_per_slot = bank.ticks_per_slot();
        // PoH still in the slot before: the slot ends a slot's ticks away, not two.
        set_working_bank(
            &mut shared,
            &bank,
            bank.max_tick_height() - 2 * ticks_per_slot,
        );
        let t0 = Instant::now();
        let state = tracker.poll(t0).unwrap();
        assert_eq!(state.tick, 0);
        assert_eq!(
            state.slot_end,
            t0 + tick_duration(&bank) * ticks_per_slot as u32
        );
    }

    #[test]
    fn test_parent_block_id_shows_up_later() {
        let Setup {
            mut shared,
            mut tracker,
            root,
            _bank_forks,
            ..
        } = setup(false);
        let bank = child(&root, 1);
        let first_tick = bank.max_tick_height() - bank.ticks_per_slot();
        set_working_bank(&mut shared, &bank, first_tick);
        let t0 = Instant::now();

        let state = tracker.poll(t0).unwrap();
        assert_eq!(state.parent, None);
        assert_eq!(tracker.poll(t0 + Duration::from_millis(1)), None);

        // Broadcast sets the parent's block id: resent at once, inside the interval.
        let parent_id = BlockId::from(Hash::new_unique());
        root.set_block_id(Some(parent_id));
        let t1 = t0 + Duration::from_millis(2);
        let state = tracker.poll(t1).unwrap();
        assert_eq!(state.parent, Some((0, parent_id)));
        assert_eq!(tracker.metrics.parent_late, 1);
        assert_eq!(tracker.metrics.parent_late_resolved, 1);
        assert_eq!(tracker.metrics.parent_late_us_max, 2_000);
        assert_eq!(tracker.metrics.parent_late_us_sum, 2_000);

        // A slot that never gets its parent is counted when the next one starts.
        let next = child(&bank, 2);
        set_working_bank(&mut shared, &next, first_tick + bank.ticks_per_slot());
        assert_eq!(tracker.poll(t1).unwrap().parent, None);
        next.set_block_id(Some(BlockId::from(Hash::new_unique())));
        let after = child(&next, 3);
        set_working_bank(&mut shared, &after, first_tick + 2 * bank.ticks_per_slot());
        assert!(tracker.poll(t1).unwrap().parent.is_some());
        assert_eq!(tracker.metrics.parent_late, 2);
        assert_eq!(tracker.metrics.parent_never, 1);
    }

    #[test]
    fn test_atomic_batches_gate() {
        let Setup {
            mut shared,
            mut tracker,
            root,
            _bank_forks,
            ..
        } = setup(false);
        let bank = child(&root, 1);
        set_working_bank_atomic(&mut shared, &bank, bank.max_tick_height() - 1, false);
        let t0 = Instant::now();
        assert_eq!(tracker.poll(t0), None);
        assert_eq!(tracker.metrics.atomic_off_polls, 1);

        shared.load().enable_atomic_batches();
        assert_eq!(tracker.poll(t0).unwrap().slot, 1);

        // A bank being replaced (Alpenglow sad handover) has no working bank.
        shared.set_bank_replacement();
        assert_eq!(tracker.poll(t0 + LEADER_STATE_INTERVAL), None);
    }

    #[test]
    fn test_leader_bank_slot() {
        for alpenglow in [false, true] {
            let Setup {
                mut shared,
                mut tracker,
                root,
                _bank_forks,
                ..
            } = setup(alpenglow);
            assert_eq!(leader_bank_slot(&shared), None);

            // Alpenglow's optimistic parent: no leader state, the bank open all the same.
            let bank = child(&root, 1);
            set_working_bank_atomic(&mut shared, &bank, bank.max_tick_height() - 1, false);
            assert_eq!(tracker.poll(Instant::now()), None);
            assert_eq!(leader_bank_slot(&shared), Some(1));

            // A bank being replaced keeps its slot open.
            shared.set_bank_replacement();
            assert_eq!(leader_bank_slot(&shared), Some(1));

            let vote_only = Arc::new(Bank::new_from_parent_with_options(
                root.clone(),
                SlotLeader::new_unique(),
                2,
                NewBankOptions {
                    vote_only_bank: true,
                },
            ));
            set_working_bank(&mut shared, &vote_only, vote_only.max_tick_height() - 1);
            assert_eq!(leader_bank_slot(&shared), Some(2));

            // Complete: closed.
            while !vote_only.is_complete() {
                vote_only.register_default_tick_for_test();
            }
            assert_eq!(leader_bank_slot(&shared), None);
        }
    }

    #[test]
    fn test_vote_only_bank() {
        let Setup {
            mut shared,
            mut tracker,
            root,
            _bank_forks,
            ..
        } = setup(false);
        let bank = Arc::new(Bank::new_from_parent_with_options(
            root,
            SlotLeader::new_unique(),
            1,
            NewBankOptions {
                vote_only_bank: true,
            },
        ));
        set_working_bank(&mut shared, &bank, bank.max_tick_height() - 1);
        assert_eq!(tracker.poll(Instant::now()), None);
        assert_eq!(tracker.metrics.vote_only_polls, 1);
    }

    #[test]
    fn test_alpenglow_slot_end() {
        let Setup {
            mut shared,
            mut tracker,
            clock,
            root,
            _bank_forks,
            ..
        } = setup(true);
        // Second slot of the window 4..=7.
        let bank = child(&root, 5);
        set_working_bank(&mut shared, &bank, 0);
        let started_at = Instant::now();
        let slot_duration = Duration::from_nanos_u128(bank.ns_per_slot_at_slot(5));

        // No clock for this window yet.
        assert_eq!(tracker.poll(started_at), None);
        clock.update_leader(8, started_at, slot_duration);
        assert_eq!(tracker.poll(started_at), None);
        assert_eq!(tracker.metrics.clock_mismatch_polls, 2);

        let clock = SharedAlpenglowSlotClock::default();
        tracker.alpenglow_slot_clock = clock.clone();
        clock.update_leader(4, started_at, slot_duration);
        let now = started_at + slot_duration;
        let state = tracker.poll(now).unwrap();
        // Two slots from the window start, less the 6 ms broadcast and 50 ms production buffers.
        let slot_end = started_at + slot_duration * 2 - Duration::from_millis(56);
        assert_eq!(state.slot_end, slot_end);
        assert_eq!(state.tick, 0);
        assert_eq!(
            state.slot_remaining_ns(now),
            Some((slot_end - now).as_nanos() as u64)
        );

        // Sad handover restarts the window clock: the slot end moves, the state goes out
        // when the interval allows.
        let restarted_at = started_at + Duration::from_millis(30);
        clock.update_leader(4, restarted_at, slot_duration);
        assert_eq!(tracker.poll(now + Duration::from_millis(1)), None);
        let state = tracker.poll(now + LEADER_STATE_INTERVAL).unwrap();
        assert_eq!(state.slot_end, slot_end + Duration::from_millis(30));

        // Past the end plus the grace, the state is dropped.
        let late = state.slot_end + LEADER_STATE_GRACE + Duration::from_nanos(1);
        assert_eq!(tracker.poll(late), None);
        assert_eq!(tracker.metrics.expired_polls, 1);
    }

    #[test]
    fn test_alpenglow_window_starting_mid_window() {
        let Setup {
            mut shared,
            mut tracker,
            clock,
            root,
            _bank_forks,
            ..
        } = setup(true);
        let started_at = Instant::now();
        let bank = child(&root, 6);
        let slot_duration = Duration::from_nanos_u128(bank.ns_per_slot_at_slot(6));
        set_working_bank(&mut shared, &bank, 0);

        // A window can start past its first slot (ParentReady for slot 5 of 4..=7). The block
        // creation loop still times slot 6 by its index in 4..=7, from the window's start.
        clock.update_leader(5, started_at, slot_duration);
        let state = tracker.poll(started_at).unwrap();
        assert_eq!(
            state.slot_end,
            started_at + slot_duration * 3 - Duration::from_millis(56)
        );

        // A clock for a later slot than the bank's is not this bank's window.
        let bank = child(&root, 4);
        set_working_bank(&mut shared, &bank, 0);
        assert_eq!(tracker.poll(started_at), None);
        assert_eq!(tracker.metrics.clock_mismatch_polls, 1);
    }

    #[test]
    fn test_alpenglow_last_block_of_window() {
        let Setup {
            mut shared,
            mut tracker,
            clock,
            root,
            _bank_forks,
            ..
        } = setup(true);
        let started_at = Instant::now();
        let bank = child(&root, 7);
        let slot_duration = Duration::from_nanos_u128(bank.ns_per_slot_at_slot(7));
        set_working_bank(&mut shared, &bank, 0);

        // The blocks before it in 4..=7 ended early: the last one opens with the window's 4 slots
        // left, all of it sent.
        clock.update_leader(4, started_at, slot_duration);
        let state = tracker.poll(started_at).unwrap();
        let remaining = slot_duration * 4 - Duration::from_millis(56);
        // More than three slots, whatever slot time the test genesis' features set.
        assert!(remaining > slot_duration * 3, "{slot_duration:?}");
        assert_eq!(state.slot_end, started_at + remaining);
        assert_eq!(
            state.slot_remaining_ns(started_at),
            Some(remaining.as_nanos() as u64)
        );
    }

    #[test]
    fn test_slot_remaining_ns_bounds() {
        let now = Instant::now();
        let state = YucaLeaderState {
            slot: 1,
            tick: 0,
            slot_cu_budget_remaining: 0,
            parent: None,
            slot_end: now + Duration::from_secs(3),
        };
        assert_eq!(state.slot_remaining_ns(now), Some(2_000_000_000));

        let state = YucaLeaderState {
            slot_end: now,
            ..state
        };
        assert_eq!(state.slot_remaining_ns(now + LEADER_STATE_GRACE), Some(0));
        assert_eq!(
            state.slot_remaining_ns(now + LEADER_STATE_GRACE + Duration::from_nanos(1)),
            None
        );
    }

    /// The run-up starts where the stock path starts holding, 20 slots before the window's first
    /// leader slot; the window proper a slot before it, goes on between its slots, and ends with
    /// its last; under Alpenglow by the slot clock.
    #[test]
    fn test_leader_window() {
        use LeaderWindow::{Ahead, Leading, Outside};

        let window = |alpenglow: bool, state: LeaderState, clock: Option<Slot>| {
            let Setup {
                mut shared,
                clock: slot_clock,
                _bank_forks,
                ..
            } = setup(alpenglow);
            shared.store(Arc::new(state));
            if let Some(slot) = clock {
                slot_clock.update(slot, Instant::now(), Duration::from_millis(400));
            }
            let migration_status = if alpenglow {
                MigrationStatus::post_migration_status()
            } else {
                MigrationStatus::default()
            };
            leader_window(&DecisionMaker::new(
                shared,
                Arc::new(migration_status),
                slot_clock,
            ))
        };
        let ticks = solana_clock::DEFAULT_TICKS_PER_SLOT;
        let Setup {
            root, _bank_forks, ..
        } = setup(false);
        let bank = child(&root, 1);

        // Tower: by the ticks to the next leader slot, 20, whose first tick is 20 * ticks + 1.
        let tower = |tick_height: u64| {
            window(
                false,
                LeaderState::new(None, tick_height, Some(20 * ticks + 1), Some((20, 23))),
                None,
            )
        };
        assert_eq!(
            window(false, LeaderState::new(None, 0, None, None), None),
            Outside
        );
        // In slot 0, the 21st slot before 20, until its first tick is in.
        assert_eq!(tower(0), Outside);
        assert_eq!(tower(1), Outside);
        // 20 slots before.
        assert_eq!(tower(2), Ahead);
        assert_eq!(tower(18 * ticks), Ahead);
        assert_eq!(tower(19 * ticks), Ahead);
        assert_eq!(tower(19 * ticks + 1), Leading);
        assert_eq!(
            window(
                false,
                LeaderState::new(Some(bank.clone()), 70, None, None),
                None
            ),
            Leading
        );

        // Alpenglow: by the slot the clock puts now at, the slots to 28 counted from it.
        let state = || LeaderState::new(None, 0, None, Some((28, 31)));
        assert_eq!(window(true, state(), Some(7)), Outside);
        assert_eq!(window(true, state(), Some(8)), Outside);
        assert_eq!(window(true, state(), Some(9)), Ahead);
        assert_eq!(window(true, state(), Some(26)), Ahead);
        assert_eq!(window(true, state(), Some(27)), Leading);
        assert_eq!(window(true, state(), Some(31)), Leading);
        assert_eq!(window(true, state(), Some(32)), Outside);
        assert_eq!(
            window(true, LeaderState::new(Some(bank), 0, None, None), None),
            Leading
        );
    }
}
