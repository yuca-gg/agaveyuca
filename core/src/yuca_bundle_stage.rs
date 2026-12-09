//! The bundle stage in Yuca mode, as the Firedancer client's pack treats Block Engine bundles
//! around the builder's ownership of the block. The bundles pending when the builder takes the
//! block are deleted, as BAM's activation clears them. Those that come while the builder owns it
//! are kept and never run: nothing local runs beside the builder's batches but votes and the
//! crank. If the block comes back to stock, mid-slot or later, the kept ones run first, in
//! order; one the builder already landed fails at execution, whole, as already processed.

use {
    crate::{
        bam_dependencies::BamConnectionState,
        banking_stage::decision_maker::{BufferedPacketsDecision, DecisionMaker},
        bundle_stage::bundle_storage::BundleStorage,
    },
    std::{
        num::Saturating,
        sync::atomic::{AtomicU8, Ordering},
    },
};

/// Whether the builder owned the block when the bundle stage last looked.
#[derive(Default)]
pub(crate) struct YucaBundleKeeper {
    owned: bool,
}

impl YucaBundleKeeper {
    /// Yuca mode's `BundleStage::block_engine_processing_enabled`: whether the stage runs its
    /// Block Engine bundles now. The builder owns the block while `bam_enabled` is past
    /// `Connecting`; then nothing runs and the storage keeps what comes, but for what stock
    /// drops too: everything, while this validator's next leader slot is far away. The bundles
    /// it deletes are added to `num_bundles_cleared`.
    pub(crate) fn block_engine_processing(
        &mut self,
        bam_enabled: &AtomicU8,
        bundle_storage: &mut BundleStorage,
        decision_maker: &DecisionMaker,
        num_bundles_cleared: &mut Saturating<u64>,
    ) -> bool {
        let owned = bam_enabled.load(Ordering::Acquire) > BamConnectionState::Connecting as u8;
        if owned != self.owned {
            self.owned = owned;
            if owned {
                let bundles = bundle_storage.clear();
                *num_bundles_cleared += bundles as u64;
                datapoint_info!("yuca-bundle_stage", ("deleted_at_takeover", bundles, i64));
            } else {
                let bundles = bundle_storage.unprocessed_bundles_len()
                    + bundle_storage.cost_model_buffered_bundles_len();
                datapoint_info!("yuca-bundle_stage", ("kept_to_stock", bundles, i64));
            }
        }
        if !owned {
            return true;
        }
        // The takeover waits for this, as BAM's does: no Block Engine bundle runs from here on.
        let _ = bam_enabled.compare_exchange(
            BamConnectionState::DrainingBlockEngine as u8,
            BamConnectionState::BlockEngineDrained as u8,
            Ordering::Release,
            Ordering::Relaxed,
        );
        if matches!(
            decision_maker.make_atomic_consume_or_forward_decision(),
            BufferedPacketsDecision::Forward
        ) {
            *num_bundles_cleared += bundle_storage.clear() as u64;
        }
        false
    }
}

#[cfg(test)]
mod tests {
    use {
        super::*,
        crate::{
            bundle_stage::bundle_storage::BundleStorageEntry, packet_bundle::VerifiedPacketBundle,
        },
        agave_votor::slot_clock::SharedAlpenglowSlotClock,
        ahash::HashSet,
        solana_genesis_config::GenesisConfig,
        solana_perf::{
            packet::{BytesPacket, PacketBatch},
            test_tx::test_tx,
        },
        solana_poh::poh_recorder::SharedLeaderState,
        solana_runtime::bank::Bank,
        solana_signature::Signature,
    };

    struct Fixture {
        bank: std::sync::Arc<Bank>,
        storage: BundleStorage,
        bam_enabled: AtomicU8,
        keeper: YucaBundleKeeper,
        cleared: Saturating<u64>,
        /// The leader slot is near: stock holds.
        hold: DecisionMaker,
        /// The leader slot is far: stock drops.
        forward: DecisionMaker,
    }

    impl Fixture {
        fn new() -> Self {
            let (bank, bank_forks) = Bank::new_with_bank_forks_for_tests(&GenesisConfig::default());
            let migration_status = bank_forks.read().unwrap().migration_status();
            let decision_maker = |leader_first_tick_height| {
                DecisionMaker::new(
                    SharedLeaderState::new(0, leader_first_tick_height, None),
                    migration_status.clone(),
                    SharedAlpenglowSlotClock::default(),
                )
            };
            Self {
                bank,
                storage: BundleStorage::with_capacity(100),
                bam_enabled: AtomicU8::new(BamConnectionState::Disconnected as u8),
                keeper: YucaBundleKeeper::default(),
                cleared: Saturating(0),
                hold: decision_maker(Some(0)),
                forward: decision_maker(None),
            }
        }

        /// Inserts a one transaction bundle and returns its signature.
        fn insert(&mut self) -> Signature {
            let tx = test_tx();
            self.storage
                .insert_bundle(
                    VerifiedPacketBundle::new(PacketBatch::from(vec![
                        BytesPacket::from_data(&tx).unwrap(),
                    ])),
                    &self.bank,
                    &self.bank,
                    &HashSet::default(),
                )
                .unwrap();
            tx.signatures[0]
        }

        fn pop(&mut self) -> Option<BundleStorageEntry> {
            self.storage.pop_bundle(self.bank.slot())
        }

        fn step(&mut self, state: BamConnectionState) -> bool {
            self.bam_enabled.store(state as u8, Ordering::Release);
            self.keeper.block_engine_processing(
                &self.bam_enabled,
                &mut self.storage,
                &self.hold,
                &mut self.cleared,
            )
        }
    }

    #[test]
    fn stock_runs_block_engine_bundles() {
        let mut fixture = Fixture::new();
        fixture.insert();
        for state in [
            BamConnectionState::Disconnected,
            BamConnectionState::Connecting,
        ] {
            assert!(fixture.step(state));
            assert_eq!(fixture.storage.unprocessed_bundles_len(), 1);
            assert_eq!(fixture.bam_enabled.load(Ordering::Acquire), state as u8);
        }
    }

    #[test]
    fn takeover_deletes_pending_then_keeps_what_comes() {
        let mut fixture = Fixture::new();
        fixture.insert();
        let retry = fixture.pop().unwrap();
        fixture.storage.retry_bundle(retry);
        fixture.insert();
        assert!(fixture.step(BamConnectionState::Disconnected));

        // The takeover deletes both queues and acknowledges it.
        assert!(!fixture.step(BamConnectionState::DrainingBlockEngine));
        assert_eq!(fixture.storage.unprocessed_bundles_len(), 0);
        assert_eq!(fixture.storage.cost_model_buffered_bundles_len(), 0);
        assert_eq!(fixture.cleared.0, 2);
        assert_eq!(
            fixture.bam_enabled.load(Ordering::Acquire),
            BamConnectionState::BlockEngineDrained as u8
        );

        // What comes while the builder owns the block is kept, and never run.
        for state in [
            BamConnectionState::BlockEngineDrained,
            BamConnectionState::Connected,
        ] {
            fixture.insert();
            assert!(!fixture.step(state));
        }
        assert_eq!(fixture.storage.unprocessed_bundles_len(), 2);
        assert_eq!(fixture.cleared.0, 2);
        assert_eq!(
            fixture.bam_enabled.load(Ordering::Acquire),
            BamConnectionState::Connected as u8
        );
    }

    #[test]
    fn hand_back_runs_kept_bundles_first() {
        let mut fixture = Fixture::new();
        assert!(!fixture.step(BamConnectionState::Connected));
        let kept = [fixture.insert(), fixture.insert()];
        assert!(fixture.step(BamConnectionState::Disconnected));
        let later = fixture.insert();

        // Stock takes the kept ones first, in order, then the later one.
        let mut popped = vec![];
        while let Some(bundle) = fixture.pop() {
            popped.push(bundle);
        }
        let signatures: Vec<_> = popped
            .iter()
            .map(|bundle| bundle.transactions[0].signatures()[0])
            .collect();
        assert_eq!(signatures, [kept[0], kept[1], later]);
        let [first, second, third] = <[_; 3]>::try_from(popped).ok().unwrap();

        // The next takeover deletes again.
        for bundle in [first, second, third] {
            fixture.storage.retry_bundle(bundle);
        }
        assert!(!fixture.step(BamConnectionState::Connected));
        assert_eq!(fixture.storage.num_packets_buffered(), 0);
    }

    #[test]
    fn owned_drops_kept_bundles_as_stock_when_the_leader_slot_is_far() {
        let mut fixture = Fixture::new();
        assert!(!fixture.step(BamConnectionState::Connected));
        fixture.insert();
        assert!(!fixture.keeper.block_engine_processing(
            &fixture.bam_enabled,
            &mut fixture.storage,
            &fixture.forward,
            &mut fixture.cleared,
        ));
        assert_eq!(fixture.storage.unprocessed_bundles_len(), 0);
        assert_eq!(fixture.cleared.0, 1);
    }
}
