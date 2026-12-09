//! Where Yuca mode differs from BAM outside the builder connection: the Block Engine stays
//! connected and its bundles are copied to the connection, and gossip keeps a lost builder's TPU
//! for a grace period.

use {
    crate::{
        bam_dependencies::BamConnectionState, packet_bundle::PacketBundle, yuca_config::YucaControl,
    },
    std::{
        sync::{Arc, atomic::AtomicU8},
        time::{Duration, Instant},
    },
    tokio::sync::mpsc,
};

/// How long gossip keeps advertising the TPU of a builder that stopped being active.
pub const YUCA_TPU_GRACE: Duration = Duration::from_secs(5);

/// Bundles the Block Engine stage copies to the Yuca connection.
pub const YUCA_BUNDLE_TEE_CAPACITY: usize = 1024;

pub type YucaBundleSender = mpsc::Sender<PacketBundle>;

/// The BAM state the Block Engine stage yields to. Under BAM it is the shared state, and the
/// stage disconnects once BAM takes over. Under Yuca the Block Engine stays connected (its
/// bundles are teed to the builder, its fee info feeds the tip crank), so the stage gets a state
/// that never leaves `Disconnected`.
pub fn block_engine_bam_state(yuca_mode: bool, bam_enabled: &Arc<AtomicU8>) -> Arc<AtomicU8> {
    if yuca_mode {
        Arc::new(AtomicU8::new(BamConnectionState::Disconnected as u8))
    } else {
        bam_enabled.clone()
    }
}

/// Copies every bundle to the connection without ever holding up the Block Engine stream.
/// Returns how many were dropped: the connection is behind, or gone.
pub fn tee_bundles(tee: Option<&YucaBundleSender>, bundles: &[PacketBundle]) -> u64 {
    let Some(tee) = tee else {
        return 0;
    };
    bundles
        .iter()
        .filter(|bundle| tee.try_send((*bundle).clone()).is_err())
        .count() as u64
}

/// Keeps advertising a builder's TPU for `YUCA_TPU_GRACE` after the builder stops being
/// active, so a switch between primary and secondary, or a short outage, leaves gossip alone.
/// Disabled at run time, there is no grace.
pub struct YucaTpuGrace {
    control: Arc<YucaControl>,
    lost_at: Option<Instant>,
    /// Graces that ran out since the last report.
    expired: u64,
}

impl YucaTpuGrace {
    pub fn new(control: Arc<YucaControl>) -> Self {
        Self {
            control,
            lost_at: None,
            expired: 0,
        }
    }

    /// Whether gossip keeps the builder's TPU it is `advertising`, now that a builder is no
    /// longer `available`.
    pub fn hold(&mut self, advertising: bool, available: bool, now: Instant) -> bool {
        if !advertising || available || !self.control.config().enabled {
            self.lost_at = None;
            return false;
        }
        let lost_at = *self.lost_at.get_or_insert(now);
        if now.saturating_duration_since(lost_at) < YUCA_TPU_GRACE {
            return true;
        }
        self.lost_at = None;
        warn!(
            "yuca: no active builder for {YUCA_TPU_GRACE:?}; advertising this validator's own TPU"
        );
        self.expired += 1;
        false
    }

    /// The builder's TPU is advertised but no builder is active: the block is this
    /// validator's own.
    pub fn holding(&self) -> bool {
        self.lost_at.is_some()
    }

    /// How long the grace has held the builder's TPU, and the graces that ran out since the last
    /// report.
    pub fn report(&mut self, now: Instant) {
        let expired = std::mem::take(&mut self.expired);
        datapoint_info!(
            "yuca_client-tpu",
            (
                "grace_ms",
                self.lost_at
                    .map(|lost_at| now.saturating_duration_since(lost_at).as_millis() as i64),
                Option<i64>
            ),
            ("grace_expired", expired, i64),
        );
    }
}

#[cfg(test)]
mod tests {
    use {
        super::*,
        crate::yuca_config::YucaConfig,
        solana_perf::packet::{BytesPacket, PacketBatch},
        std::sync::atomic::Ordering,
    };

    fn grace() -> (Arc<YucaControl>, YucaTpuGrace) {
        let control = Arc::new(YucaControl::new(
            YucaConfig::parse("127.0.0.1:9000").unwrap(),
        ));
        (control.clone(), YucaTpuGrace::new(control))
    }

    #[test]
    fn tpu_grace_holds_five_seconds() {
        let (_control, mut grace) = grace();
        let start = Instant::now();

        // Not advertising a builder, or one is available: nothing to hold.
        assert!(!grace.hold(false, false, start));
        assert!(!grace.hold(true, true, start));
        assert!(!grace.holding());

        assert!(grace.hold(true, false, start));
        assert!(grace.holding());
        assert!(grace.hold(true, false, start + Duration::from_millis(4999)));
        assert!(!grace.hold(true, false, start + YUCA_TPU_GRACE));
        assert!(!grace.holding());
        assert_eq!(grace.expired, 1);
        grace.report(start + YUCA_TPU_GRACE);
        assert_eq!(grace.expired, 0);
    }

    #[test]
    fn tpu_grace_restarts_when_a_builder_comes_back() {
        let (_control, mut grace) = grace();
        let start = Instant::now();
        assert!(grace.hold(true, false, start));
        assert!(!grace.hold(true, true, start + Duration::from_secs(4)));
        assert!(grace.hold(true, false, start + Duration::from_secs(8)));
        assert!(grace.hold(true, false, start + Duration::from_secs(12)));
        assert!(!grace.hold(true, false, start + Duration::from_secs(13)));
    }

    #[test]
    fn tpu_grace_none_when_disabled() {
        let (control, mut grace) = grace();
        let start = Instant::now();
        assert!(grace.hold(true, false, start));
        control.update(Some(false), None).unwrap();
        assert!(!grace.hold(true, false, start + Duration::from_secs(1)));
        assert!(!grace.holding());
    }

    #[test]
    fn block_engine_follows_bam_only_in_bam_mode() {
        let bam_enabled = Arc::new(AtomicU8::new(BamConnectionState::Connected as u8));
        assert!(Arc::ptr_eq(
            &block_engine_bam_state(false, &bam_enabled),
            &bam_enabled
        ));
        let yuca = block_engine_bam_state(true, &bam_enabled);
        assert_eq!(
            yuca.load(Ordering::Acquire),
            BamConnectionState::Disconnected as u8
        );
    }

    #[test]
    fn tee_copies_and_never_blocks() {
        let bundle = |id: &str| {
            PacketBundle::new(
                PacketBatch::from(vec![BytesPacket::from_bytes(None, vec![1u8; 8])]),
                id.to_owned(),
            )
        };
        let bundles = [bundle("a"), bundle("b"), bundle("c")];
        assert_eq!(tee_bundles(None, &bundles), 0);

        let (sender, mut receiver) = mpsc::channel(2);
        assert_eq!(tee_bundles(Some(&sender), &bundles), 1);
        assert_eq!(receiver.try_recv().unwrap().batch(), bundles[0].batch());
        assert_eq!(receiver.try_recv().unwrap().batch(), bundles[1].batch());
        assert!(receiver.try_recv().is_err());

        drop(receiver);
        assert_eq!(tee_bundles(Some(&sender), &bundles), 3);
    }
}
