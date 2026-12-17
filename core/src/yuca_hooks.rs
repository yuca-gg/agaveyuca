//! Where Yuca mode differs from BAM outside the builder connection: the Block Engine stays
//! connected and its bundles are copied to the connection, the transactions the validator
//! receives on its own are copied to it while a builder owns the block, and gossip keeps a lost
//! builder's TPU for a grace period.

use {
    crate::{
        bam_dependencies::BamConnectionState, packet_bundle::PacketBundle, yuca_config::YucaControl,
    },
    agave_banking_stage_ingress_types::BankingPacketBatch,
    solana_perf::packet::{PacketBatch, PacketFlags},
    std::{
        sync::{
            Arc,
            atomic::{AtomicBool, AtomicU8, AtomicU64, Ordering},
        },
        time::{Duration, Instant, SystemTime},
    },
    tokio::sync::mpsc,
};

/// How long gossip keeps advertising the TPU of a builder that stopped being active.
pub const YUCA_TPU_GRACE: Duration = Duration::from_secs(5);

/// Bundles the Block Engine stage copies to the Yuca connection.
pub const YUCA_BUNDLE_TEE_CAPACITY: usize = 1024;

/// Packet batches the banking channel copies to the Yuca connection.
pub const YUCA_TXN_TAP_CAPACITY: usize = 1024;

/// Marks a Block Engine packet (`SubscribePackets`) on its way through sigverify, so the tap
/// tells it from this validator's own TPU. The flag is free upstream and read nowhere else.
pub const BLOCK_ENGINE_PACKET: PacketFlags = PacketFlags::UNUSED_0;

/// A Block Engine bundle as the stage received it.
pub struct TeedBundle {
    pub bundle: PacketBundle,
    pub received: Instant,
    /// From the Block Engine's timestamp on the bundle to `received`, by the two wall clocks:
    /// their offset included, 0 without a timestamp or if negative.
    pub be_rx_delay_us: u32,
}

pub type YucaBundleSender = mpsc::Sender<TeedBundle>;

/// Microseconds from the Block Engine's timestamp, `(seconds, nanos)` since the Unix epoch, to
/// now, saturating.
pub fn be_rx_delay_us(timestamp: Option<(i64, i32)>) -> u32 {
    let Some(sent) = timestamp.and_then(|(seconds, nanos)| {
        Some(Duration::new(
            u64::try_from(seconds).ok()?,
            u32::try_from(nanos).ok()?,
        ))
    }) else {
        return 0;
    };
    let now = SystemTime::now()
        .duration_since(SystemTime::UNIX_EPOCH)
        .unwrap_or_default();
    u32::try_from(now.saturating_sub(sent).as_micros()).unwrap_or(u32::MAX)
}

pub fn mark_block_engine_packets(batch: &mut PacketBatch) {
    for packet in batch {
        packet.meta_mut().flags |= BLOCK_ENGINE_PACKET;
    }
}

/// A batch a [`YucaTxnTap`] copied.
pub struct TappedBatch {
    pub batch: BankingPacketBatch,
    /// When it was copied.
    pub received: Instant,
    /// Whether it was copied in the forward window, where the stock scheduler keeps it.
    pub forward_window: bool,
}

/// Takes what a [`YucaTxnTap`] copies.
pub type YucaTxnReceiver = mpsc::Receiver<TappedBatch>;

/// Copies what sigverify hands the banking stage to the Yuca connection while a builder owns the
/// block, each batch marked in the forward window, where the stock scheduler only buffers it, or
/// outside it, where it drops it. Never holds up the banking channel: a batch
/// the connection has no room for is dropped and counted.
pub struct YucaTxnTap {
    /// Set by the connection while a builder owns the block.
    on: AtomicBool,
    /// Set by the connection in the forward window.
    forward_window: AtomicBool,
    sender: mpsc::Sender<TappedBatch>,
    /// Packets of the batches dropped since the last report.
    dropped: AtomicU64,
}

impl YucaTxnTap {
    pub fn new() -> (Arc<Self>, YucaTxnReceiver) {
        let (sender, receiver) = mpsc::channel(YUCA_TXN_TAP_CAPACITY);
        let tap = Self {
            on: AtomicBool::new(false),
            forward_window: AtomicBool::new(false),
            sender,
            dropped: AtomicU64::new(0),
        };
        (Arc::new(tap), receiver)
    }

    pub fn tee(&self, batch: &BankingPacketBatch) {
        if self.on.load(Ordering::Relaxed)
            && self
                .sender
                .try_send(TappedBatch {
                    batch: batch.clone(),
                    received: Instant::now(),
                    forward_window: self.forward_window.load(Ordering::Relaxed),
                })
                .is_err()
        {
            self.dropped
                .fetch_add(batch.len() as u64, Ordering::Relaxed);
        }
    }

    pub fn set_on(&self, on: bool, forward_window: bool) {
        self.on.store(on, Ordering::Relaxed);
        self.forward_window.store(forward_window, Ordering::Relaxed);
    }

    pub fn take_dropped(&self) -> u64 {
        self.dropped.swap(0, Ordering::Relaxed)
    }
}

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

/// Copies every bundle to the connection without ever holding up the Block Engine stream, each
/// with its `be_rx_delay_us`. Returns how many were dropped: the connection is behind, or gone.
pub fn tee_bundles(
    tee: Option<&YucaBundleSender>,
    bundles: &[PacketBundle],
    be_rx_delays_us: &[u32],
) -> u64 {
    let Some(tee) = tee else {
        return 0;
    };
    let received = Instant::now();
    bundles
        .iter()
        .zip(be_rx_delays_us)
        .filter(|&(bundle, &be_rx_delay_us)| {
            let bundle = TeedBundle {
                bundle: bundle.clone(),
                received,
                be_rx_delay_us,
            };
            tee.try_send(bundle).is_err()
        })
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

    /// Whether this validator's own TPU packets go to sigverify with a builder's TPU advertised:
    /// while the grace holds it, and while the active builder takes them forwarded.
    pub fn takes_packets(&self) -> bool {
        self.holding() || self.control.forwards_txns()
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
        let bundle = |byte: u8| {
            PacketBundle::new(PacketBatch::from(vec![BytesPacket::from_bytes(
                None,
                vec![byte; 8],
            )]))
        };
        let bundles = [bundle(1), bundle(2), bundle(3)];
        let delays = [10, 20, 30];
        assert_eq!(tee_bundles(None, &bundles, &delays), 0);

        let (sender, mut receiver) = mpsc::channel(2);
        assert_eq!(tee_bundles(Some(&sender), &bundles, &delays), 1);
        for (bundle, delay) in bundles[..2].iter().zip(delays) {
            let teed = receiver.try_recv().unwrap();
            assert_eq!(teed.bundle.take(), bundle.clone().take());
            assert_eq!(teed.be_rx_delay_us, delay);
        }
        assert!(receiver.try_recv().is_err());

        drop(receiver);
        assert_eq!(tee_bundles(Some(&sender), &bundles, &delays), 3);
    }

    #[test]
    fn be_rx_delay_from_the_block_engine_timestamp() {
        let at = |ago: Duration| {
            let sent = SystemTime::now()
                .duration_since(SystemTime::UNIX_EPOCH)
                .unwrap()
                - ago;
            Some((sent.as_secs() as i64, sent.subsec_nanos() as i32))
        };
        assert_eq!(be_rx_delay_us(None), 0);
        let delay = be_rx_delay_us(at(Duration::from_millis(250)));
        assert!((250_000..1_250_000).contains(&delay), "{delay}");
        // Ahead of this clock, malformed, or over what the field holds.
        assert_eq!(be_rx_delay_us(Some((i64::MAX / 2, 0))), 0);
        assert_eq!(be_rx_delay_us(Some((-1, 0))), 0);
        assert_eq!(be_rx_delay_us(Some((1, -1))), 0);
        assert_eq!(be_rx_delay_us(at(Duration::from_secs(5000))), u32::MAX);
    }

    #[test]
    fn txn_tap_copies_only_while_on_and_never_blocks() {
        let (tap, mut receiver) = YucaTxnTap::new();
        let batch = || {
            let mut batch = PacketBatch::from(vec![BytesPacket::from_bytes(None, vec![1u8; 8]); 3]);
            mark_block_engine_packets(&mut batch);
            Arc::new(batch)
        };
        tap.tee(&batch());
        assert!(receiver.try_recv().is_err());

        tap.set_on(true, false);
        tap.tee(&batch());
        assert!(!receiver.try_recv().unwrap().forward_window);
        tap.set_on(true, true);
        tap.tee(&batch());
        let teed = receiver.try_recv().unwrap();
        assert!(teed.forward_window);
        assert!(
            teed.batch
                .iter()
                .all(|packet| packet.meta().flags.contains(BLOCK_ENGINE_PACKET))
        );

        for _ in 0..YUCA_TXN_TAP_CAPACITY + 2 {
            tap.tee(&batch());
        }
        assert_eq!(tap.take_dropped(), 6);
        assert_eq!(tap.take_dropped(), 0);

        tap.set_on(false, true);
        tap.tee(&batch());
        assert_eq!(tap.take_dropped(), 0);
    }
}
