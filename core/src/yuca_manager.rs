//! The Yuca client: a session with each builder of `YucaControl::config()`, the primary and
//! the secondary, and the active one driving the BAM path in place of `BamManager`.
//!
//! - A session is healthy once live with a config on its connection. The active session is the
//!   first healthy one whose last heartbeat does not say standby and that has a TPU (its config's,
//!   or the one it gave before); none if both are standby, down or without a TPU, the client is
//!   disabled, or the Block Engine has reported no block builder yet (the BAM path runs no batch
//!   before the tip crank, and cranks only with one). Both building: the primary builds, counted
//!   once per episode. Every switch, mid-slot included, is counted.
//! - While a session is active: `bam_enabled` goes to `Connected` through the Block Engine drain
//!   as under BAM, `bam_tpu_info` is the builder's TPU, and the shred receivers are the builder's.
//!   Otherwise `Disconnected`: the block is this validator's.
//! - The active session's batches go to the BAM receive path under an id of the client's own,
//!   which maps back to (session, the builder's `seq_id`, arrival), so each result goes back to
//!   the session the batch came from, with its `leader_residence_us`. A session that is not the
//!   active one gets `OUTSIDE_LEADER_SLOT` for what it sends.
//! - A switch of builder retires the batches handed to the BAM path before it: the BAM scheduler
//!   drops those that have not started, unanswered ([`RetiredBatches`]); the new builder never saw
//!   them. One running already ends and is answered as before, and one the BAM receive path
//!   refuses before the scheduler sees it is still answered, never as committed.
//! - A leader slot belongs to the session active, the block its own, as the slot's first leader
//!   state comes; to none if there is none, or after a switch. Only that session gets the slot's
//!   leader states, so a builder that becomes active mid-slot starts at the next slot: it would
//!   build on what it never saw, the slot's batches of the builder before or of the stock
//!   scheduler. A slot whose bank is open while the stock path holds the block, leader state or
//!   not (Alpenglow's optimistic parent, a vote-only bank, a set-identity mid-slot), stays this
//!   validator's to its end: a takeover waits for its bank to close.
//! - The Block Engine bundles teed by the Block Engine stage go to the active session's
//!   `ForwardBundles` streams (`YucaConfig::bundle_streams` per session), in order, each on the
//!   next stream, round robin, with room for it now.
//! - The identity is the one of the `ClusterInfo`, which set-identity sets once everything else
//!   took the new key: then both sessions close and are redone with it, at once. A set-identity
//!   that fails before leaves the client on the old one.
//! - Every second the counts since the last report and the gauges go out as datapoints, one per
//!   group: `yuca_client` (the block), `-leader_state`, `-batch` (with the ingress by slot of
//!   `yuca_ingress`), `-result`, `-bundle`, and by session `-session` and `-disconnect`, by
//!   bundle stream `-bundle_stream`. Histograms go as p50, p90, p99 and max.

use {
    crate::{
        bam_dependencies::{BamConnectionState, BamDependencies, BamOutboundMessage},
        packet_bundle::PacketBundle,
        proxy::block_engine_stage::BlockBuilderFeeInfo,
        yuca_config::{
            MAX_YUCA_BUILDERS, MAX_YUCA_BUNDLE_STREAMS, YucaBuilder, YucaConfig, YucaControl,
            YucaSessionState, YucaSessionStatus, YucaStatus,
        },
        yuca_convert::{
            BundleDrop, batches_to_bam, forwarded_bundle, leader_state_to_yuca, result_to_yuca,
            shred_addrs, tpu_addrs,
        },
        yuca_ingress::IngressTracker,
        yuca_leader_state::{YucaLeaderState, YucaLeaderStateTracker, leader_bank_slot},
        yuca_session::{
            Connection, ConnectionCounters, ConnectionEvent, DisconnectReason, EVENT_CAPACITY,
            Event, HeartBeat,
        },
    },
    agave_votor::slot_clock::SharedAlpenglowSlotClock,
    agave_votor_messages::migration::MigrationStatus,
    arc_swap::ArcSwap,
    arrayvec::ArrayVec,
    histogram::Histogram,
    jito_protos::proto::{
        bam_types,
        yuca_api::{
            ForwardBundlesMessage, SchedulerMessage, SchedulerMessageV0, forward_bundles_message,
            scheduler_message::VersionedMsg, scheduler_message_v0::Msg,
        },
        yuca_types::{
            AtomicTxnBatchResult, ForwardedBundle, MultipleAtomicTxnBatch,
            MultipleAtomicTxnBatchResult, NotCommitted, SchedulingError, atomic_txn_batch_result,
            not_committed,
        },
    },
    rand::Rng,
    solana_clock::Slot,
    solana_gossip::cluster_info::ClusterInfo,
    solana_keypair::Keypair,
    solana_metrics::datapoint::DataPoint,
    solana_poh::poh_recorder::PohRecorder,
    solana_pubkey::Pubkey,
    solana_signer::Signer,
    solana_turbine::ShredReceiverAddresses,
    std::{
        collections::{HashMap, VecDeque},
        net::SocketAddr,
        sync::{
            Arc, RwLock,
            atomic::{AtomicBool, AtomicU8, AtomicU64, Ordering},
        },
        thread::{self, JoinHandle},
        time::{Duration, Instant, SystemTime},
    },
    tokio::{
        runtime::Handle,
        sync::mpsc::{self, error::TrySendError},
    },
};

/// The first reconnect waits [1/2, 1) of this, doubled per failure up to 1 s.
const BACKOFF: Duration = Duration::from_millis(250);
const BACKOFF_LG_MAX: u32 = 2;
/// The loop runs at least this often: the leader state, the drain, exit.
const LOOP_INTERVAL: Duration = Duration::from_millis(1);
/// More batches in one message drop the message whole.
const MAX_BATCHES_PER_MESSAGE: usize = 8;
/// Results waiting per session for its scheduler stream. One dropped with the stream up closes the
/// session.
const MAX_RESULTS_QUEUED: usize = 2048;
const MAX_RESULTS_PER_MESSAGE: usize = 64;
/// Results taken from the BAM path per turn of the loop.
const MAX_RESULTS_PER_TURN: usize = 1024;
/// Bundles waiting for a stream with room, the oldest evicted: a Block Engine burst at the leader's
/// slots, while the builder opens its 64 KiB HTTP/2 windows back only as it reads.
const MAX_BUNDLES_QUEUED: usize = 256;
/// A batch the BAM path drops unanswered (a hand-back) is forgotten this long after it came.
const BATCH_ID_TTL: Duration = Duration::from_secs(30);
const NO_SESSION_WARN_INTERVAL: Duration = Duration::from_secs(30);
const METRICS_INTERVAL: Duration = Duration::from_secs(1);
const SESSION_NAMES: [&str; MAX_YUCA_BUILDERS] = ["primary", "secondary"];
const BUNDLE_STREAM_NAMES: [&str; MAX_YUCA_BUNDLE_STREAMS] = ["0", "1", "2", "3"];

/// Whatever the client works with.
pub struct YucaDependencies {
    pub exit: Arc<AtomicBool>,
    pub control: Arc<YucaControl>,
    /// The identity the sessions prove is the one here.
    pub cluster_info: Arc<ClusterInfo>,
    pub bam_enabled: Arc<AtomicU8>,
    pub bam_tpu_info: Arc<ArcSwap<Option<(SocketAddr, SocketAddr)>>>,
    pub bam_shred_receiver_addresses: Arc<ArcSwap<ShredReceiverAddresses>>,
    pub batch_sender: crossbeam_channel::Sender<bam_types::MultipleAtomicTxnBatch>,
    /// The BAM scheduler's.
    pub retired: Arc<RetiredBatches>,
    /// The results the BAM path dropped, its outbound channel full or closed.
    pub results_dropped: Arc<AtomicU64>,
    pub outbound_receiver: mpsc::Receiver<BamOutboundMessage>,
    pub bundle_receiver: mpsc::Receiver<PacketBundle>,
    pub block_builder_fee_info: Arc<ArcSwap<BlockBuilderFeeInfo>>,
    /// The leader state due at an instant (`YucaLeaderStateTracker::poll`).
    pub leader_state: Box<dyn FnMut(Instant) -> Option<YucaLeaderState> + Send>,
    /// The slot of the leader bank open now, leader state or not (`leader_bank_slot`).
    pub leader_bank_slot: Box<dyn FnMut() -> Option<Slot> + Send>,
}

pub struct YucaManager {
    thread: JoinHandle<()>,
}

impl YucaManager {
    /// The client of the BAM path in `bam`, in Yuca mode.
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        exit: Arc<AtomicBool>,
        control: Arc<YucaControl>,
        bam: &BamDependencies,
        outbound_receiver: mpsc::Receiver<BamOutboundMessage>,
        bundle_receiver: mpsc::Receiver<PacketBundle>,
        poh_recorder: &RwLock<PohRecorder>,
        migration_status: Arc<MigrationStatus>,
        alpenglow_slot_clock: SharedAlpenglowSlotClock,
    ) -> Self {
        let shared_leader_state = poh_recorder.read().unwrap().shared_leader_state();
        let mut tracker = YucaLeaderStateTracker::new(
            shared_leader_state.clone(),
            migration_status,
            alpenglow_slot_clock,
        );
        Self::start(YucaDependencies {
            exit,
            control,
            cluster_info: bam.cluster_info.clone(),
            bam_enabled: bam.bam_enabled.clone(),
            bam_tpu_info: bam.bam_tpu_info.clone(),
            bam_shred_receiver_addresses: bam.bam_shred_receiver_addresses.clone(),
            batch_sender: bam.batch_sender.clone(),
            retired: bam.yuca_retired.clone(),
            results_dropped: bam.yuca_results_dropped.clone(),
            outbound_receiver,
            bundle_receiver,
            block_builder_fee_info: bam.block_builder_fee_info.clone(),
            leader_state: Box::new(move |now| tracker.poll(now)),
            leader_bank_slot: Box::new(move || leader_bank_slot(&shared_leader_state)),
        })
    }

    pub fn start(dependencies: YucaDependencies) -> Self {
        let thread = thread::Builder::new()
            .name("solYuca".to_owned())
            .spawn(move || {
                let runtime = tokio::runtime::Builder::new_multi_thread()
                    .worker_threads(2)
                    .thread_name("solYucaRt")
                    .enable_all()
                    .build()
                    .expect("yuca: tokio runtime");
                runtime.block_on(Manager::run(dependencies, runtime.handle().clone()));
            })
            .expect("yuca: manager thread");
        Self { thread }
    }

    pub fn join(self) -> thread::Result<()> {
        self.thread.join()
    }
}

/// The batches the BAM scheduler drops, unanswered, before they run: those the client handed to
/// the BAM path before its last switch of builder, by the id it gave them. Never set under BAM.
#[derive(Debug, Default)]
pub struct RetiredBatches {
    /// 0: none. Else `1 << 32 | floor`: the 2^31 ids before `floor`, wrapping. The client gives
    /// its ids in order, so those given before the switch are before `floor` and those after are
    /// not; it clears the floor once the ones before are gone (`BATCH_ID_TTL`), ages before its
    /// ids come round.
    floor: AtomicU64,
    /// Those the scheduler dropped since the last report.
    dropped: AtomicU64,
}

impl RetiredBatches {
    /// Whether the BAM scheduler drops the batch `seq_id`, counted if so.
    pub fn drops(&self, seq_id: u32) -> bool {
        // Relaxed: the floor publishes nothing else, and a batch given after it was set reaches
        // the scheduler through the batch channels, ordered after the store.
        let floor = self.floor.load(Ordering::Relaxed);
        let retired = floor != 0 && (1..=1 << 31).contains(&(floor as u32).wrapping_sub(seq_id));
        if retired {
            self.dropped.fetch_add(1, Ordering::Relaxed);
        }
        retired
    }

    pub(crate) fn retire_before(&self, floor: u32) {
        self.floor
            .store(1 << 32 | u64::from(floor), Ordering::Relaxed);
    }

    fn clear(&self) {
        self.floor.store(0, Ordering::Relaxed);
    }

    fn take_dropped(&self) -> u64 {
        self.dropped.swap(0, Ordering::Relaxed)
    }
}

/// Where a batch handed to the BAM path came from.
struct BatchOwner {
    session: usize,
    generation: u64,
    seq_id: u32,
    arrival: Instant,
}

#[derive(Default)]
struct SessionMetrics {
    connect: u64,
    disconnect: u64,
    disconnect_reason: [u64; DisconnectReason::ALL.len()],
    /// Scheduler streams that went live (the proof taken), and live ones that closed.
    live: u64,
    stream_down: u64,
}

/// RFC 9002's smoothed round trip and its deviation, from the samples of one connection.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Rtt {
    sample: Duration,
    smoothed: Duration,
    deviation: Duration,
}

impl Rtt {
    fn update(rtt: Option<Self>, sample: Duration) -> Self {
        match rtt {
            None => Self {
                sample,
                smoothed: sample,
                deviation: sample / 2,
            },
            Some(Self {
                smoothed,
                deviation,
                ..
            }) => Self {
                sample,
                smoothed: (smoothed * 7 + sample) / 8,
                deviation: (deviation * 3 + smoothed.abs_diff(sample)) / 4,
            },
        }
    }
}

struct Session {
    builder: YucaBuilder,
    /// `YucaConfig::builder_updates` this session follows.
    builder_updates: u64,
    connection: Option<Connection>,
    counters: Arc<ConnectionCounters>,
    authenticating: bool,
    live: bool,
    standby: bool,
    /// A config came on this connection.
    config_ok: bool,
    /// The last config, kept across reconnects, and when it came.
    config: Option<(jito_protos::proto::yuca_types::YucaConfig, Instant)>,
    /// The round trip of this connection's config calls.
    rtt: Option<Rtt>,
    /// This connection's last heartbeat.
    last_heart_beat: Option<Instant>,
    /// The builder's heartbeat send time to its arrival, by the two wall clocks; cleared by each
    /// report.
    heartbeat_delay_us: Histogram,
    /// Between two heartbeats of one connection.
    heartbeat_gap_us: Histogram,
    stream: Option<mpsc::Sender<SchedulerMessage>>,
    /// The last `try_reserve` of `stream` for results found it full, not closed.
    stream_full: bool,
    /// By index, those open.
    bundle_streams: [Option<mpsc::Sender<ForwardBundlesMessage>>; MAX_YUCA_BUNDLE_STREAMS],
    /// The bundle stream the round robin tries first.
    bundle_next: usize,
    backoff_lg: u32,
    backoff_until: Instant,
    /// A new one drops what is owed to the old one: a closed connection, a new identity, a new
    /// builder, a disable.
    generation: u64,
    /// With the refusal, for those the client answered itself, and the batch's arrival: the
    /// residence is stamped as the result goes out.
    results: VecDeque<(AtomicTxnBatchResult, Option<Refusal>, Instant)>,
    metrics: SessionMetrics,
}

impl Session {
    fn new(builder: YucaBuilder, builder_updates: u64, generation: u64, now: Instant) -> Self {
        Self {
            builder,
            builder_updates,
            connection: None,
            counters: Arc::default(),
            authenticating: false,
            live: false,
            standby: false,
            config_ok: false,
            config: None,
            rtt: None,
            last_heart_beat: None,
            heartbeat_delay_us: histogram(),
            heartbeat_gap_us: histogram(),
            stream: None,
            stream_full: false,
            bundle_streams: Default::default(),
            bundle_next: 0,
            backoff_lg: 0,
            backoff_until: now,
            generation,
            results: VecDeque::new(),
            metrics: SessionMetrics::default(),
        }
    }

    fn state(&self) -> YucaSessionState {
        match (
            &self.connection,
            self.live,
            self.config_ok,
            self.authenticating,
        ) {
            (None, ..) => YucaSessionState::Disconnected,
            (Some(_), true, true, _) => YucaSessionState::Healthy,
            (Some(_), true, false, _) => YucaSessionState::Live,
            (Some(_), false, _, true) => YucaSessionState::Authenticating,
            (Some(_), false, _, false) => YucaSessionState::Connecting,
        }
    }

    fn healthy(&self) -> bool {
        self.state() == YucaSessionState::Healthy
    }

    fn heart_beat(&mut self, heart_beat: HeartBeat) {
        self.standby = heart_beat.standby;
        record(&mut self.heartbeat_delay_us, heart_beat.delay_us);
        if let Some(last) = self.last_heart_beat.replace(heart_beat.arrival) {
            let gap = heart_beat.arrival.saturating_duration_since(last);
            record(&mut self.heartbeat_gap_us, gap.as_micros() as u64);
        }
    }

    /// The config of this connection, if one came.
    fn current_config(&self) -> Option<&jito_protos::proto::yuca_types::YucaConfig> {
        self.config
            .as_ref()
            .filter(|_| self.config_ok)
            .map(|(config, _)| config)
    }
}

/// Why the client answered a batch itself, never handing it to the BAM path.
#[derive(Clone, Copy, Debug)]
enum Refusal {
    /// Its builder is not the active one.
    NotActive,
    /// The block is not the builder's yet.
    NotOwned,
    /// The BAM path had no room.
    NoRoom,
}

impl Refusal {
    fn error(self) -> SchedulingError {
        match self {
            Self::NotActive => SchedulingError::OutsideLeaderSlot,
            Self::NotOwned | Self::NoRoom => SchedulingError::ContainerFull,
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum LeaderStateOutcome {
    Sent,
    Expired,
    NoStream,
    Blocked,
}

#[derive(Default)]
struct Metrics {
    active_switch: u64,
    both_active: u64,
    /// A session became active with none before, and none is active any more.
    healthy_up: u64,
    healthy_down: u64,
    takeover: u64,
    /// Leader slots a takeover waited for, their bank open with the stock path holding the block.
    takeover_deferred: u64,
    release: u64,
    leader_state_sent: u64,
    leader_state_replaced: u64,
    leader_state_expired: u64,
    leader_state_no_stream: u64,
    leader_state_blocked: u64,
    batch_message_rx: u64,
    batch_message_malformed: u64,
    batch_forwarded: u64,
    txn_forwarded: u64,
    /// Refused: its builder is not the active one, or the block is not the builder's yet.
    batch_not_active: u64,
    batch_not_owned: u64,
    batch_no_room: u64,
    /// Sent, by kind.
    result_committed: u64,
    result_transaction_error: u64,
    /// All of them; by reason, from the BAM path or the client's own refusals, below.
    result_scheduling_error: u64,
    result_poh_timeout: u64,
    result_outside_leader_slot_bam: u64,
    result_container_full_bam: u64,
    result_outside_leader_slot_not_active: u64,
    result_container_full_not_owned: u64,
    result_container_full_no_room: u64,
    result_deserialization: u64,
    result_generic: u64,
    result_message: u64,
    /// The scheduler stream had no room for a message of results: they wait.
    result_message_blocked: u64,
    result_dropped_stale: u64,
    result_dropped_unknown: u64,
    result_dropped_full: u64,
    /// By bundle stream.
    bundle_sent: [u64; MAX_YUCA_BUNDLE_STREAMS],
    bundle_stream_full: [u64; MAX_YUCA_BUNDLE_STREAMS],
    /// Refused by `forwarded_bundle`, by `BundleDrop`.
    bundle_dropped_packet_count: u64,
    bundle_dropped_discarded: u64,
    bundle_dropped_oversized: u64,
    bundle_dropped_no_session: u64,
    bundle_dropped_queue_full: u64,
}

impl Metrics {
    /// A result sent: `refusal` if the client answered the batch itself.
    fn count_result(&mut self, result: &AtomicTxnBatchResult, refusal: Option<Refusal>) {
        let reason = match &result.result {
            Some(atomic_txn_batch_result::Result::Committed(_)) => {
                self.result_committed += 1;
                return;
            }
            Some(atomic_txn_batch_result::Result::NotCommitted(NotCommitted {
                reason: Some(reason),
            })) => reason,
            _ => {
                self.result_generic += 1;
                return;
            }
        };
        let error = match reason {
            not_committed::Reason::SchedulingError(error) => *error,
            not_committed::Reason::TransactionError(_) => {
                self.result_transaction_error += 1;
                return;
            }
            not_committed::Reason::DeserializationError(_) => {
                self.result_deserialization += 1;
                return;
            }
            not_committed::Reason::GenericInvalid(_) => {
                self.result_generic += 1;
                return;
            }
        };
        self.result_scheduling_error += 1;
        let by_reason = match (refusal, SchedulingError::try_from(error)) {
            (Some(Refusal::NotActive), _) => &mut self.result_outside_leader_slot_not_active,
            (Some(Refusal::NotOwned), _) => &mut self.result_container_full_not_owned,
            (Some(Refusal::NoRoom), _) => &mut self.result_container_full_no_room,
            (None, Ok(SchedulingError::PohTimeout)) => &mut self.result_poh_timeout,
            (None, Ok(SchedulingError::OutsideLeaderSlot)) => {
                &mut self.result_outside_leader_slot_bam
            }
            (None, Ok(SchedulingError::ContainerFull)) => &mut self.result_container_full_bam,
            // A reason this client does not know: in the total only.
            (None, Err(_)) => return,
        };
        *by_reason += 1;
    }
}

struct Manager {
    exit: Arc<AtomicBool>,
    control: Arc<YucaControl>,
    cluster_info: Arc<ClusterInfo>,
    /// The identity the sessions prove.
    identity: Arc<Keypair>,
    bam_enabled: Arc<AtomicU8>,
    bam_tpu_info: Arc<ArcSwap<Option<(SocketAddr, SocketAddr)>>>,
    bam_shred_receiver_addresses: Arc<ArcSwap<ShredReceiverAddresses>>,
    batch_sender: crossbeam_channel::Sender<bam_types::MultipleAtomicTxnBatch>,
    retired: Arc<RetiredBatches>,
    results_dropped: Arc<AtomicU64>,
    /// The last switch that retired batches, until the floor is cleared.
    retired_at: Option<Instant>,
    block_builder_fee_info: Arc<ArcSwap<BlockBuilderFeeInfo>>,
    leader_state_source: Box<dyn FnMut(Instant) -> Option<YucaLeaderState> + Send>,
    leader_bank_slot: Box<dyn FnMut() -> Option<Slot> + Send>,
    runtime: Handle,
    events: mpsc::Sender<Event>,

    config: Arc<YucaConfig>,
    enabled: bool,
    sessions: Vec<Session>,
    next_connection: u64,
    next_generation: u64,
    active: Option<usize>,
    last_active: Option<usize>,
    both_active: bool,
    /// The Block Engine has reported no block builder, so no session can be the active one.
    no_block_builder: bool,
    /// The session whose config gave the TPU in `bam_tpu_info`.
    tpu_from: Option<usize>,

    batches: HashMap<u32, BatchOwner>,
    next_batch_id: u32,
    leader_state: Option<YucaLeaderState>,
    leader_pending: bool,
    /// The leader slot under way and the session it belongs to: from the slot's first leader
    /// state, or from its bank open while the stock path held the block (no session's).
    slot_builder: Option<(Slot, Option<usize>)>,
    /// The last slot a takeover waited for.
    deferred_slot: Option<Slot>,
    ingress: IngressTracker,
    bundles: VecDeque<ForwardedBundle>,
    /// By bundle stream, those the head of `bundles` found full.
    bundle_full_mask: u8,
    next_bundle_id: u64,

    status: YucaStatus,
    no_session_since: Option<Instant>,
    last_purge: Instant,
    last_metrics: Instant,
    metrics: Metrics,
}

/// At exit, a panic included: the connections close and the block is this validator's, or a
/// builder would hold it with no client left to feed it.
impl Drop for Manager {
    fn drop(&mut self) {
        self.sessions.clear();
        self.set_bam_state(None);
    }
}

impl Manager {
    async fn run(dependencies: YucaDependencies, runtime: Handle) {
        let (mut manager, mut outbound_receiver, mut bundle_receiver, mut event_receiver) =
            Self::new(dependencies, runtime);
        info!(
            "yuca: client {}, builders {:?}",
            if manager.enabled {
                "enabled"
            } else {
                "disabled"
            },
            manager.config.builders
        );

        let mut tick = tokio::time::interval(LOOP_INTERVAL);
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        while !manager.exit.load(Ordering::Relaxed) {
            tokio::select! {
                biased;
                Some(message) = outbound_receiver.recv() => {
                    manager.on_outbound(message);
                    for _ in 1..MAX_RESULTS_PER_TURN {
                        let Ok(message) = outbound_receiver.try_recv() else { break };
                        manager.on_outbound(message);
                    }
                }
                Some(event) = event_receiver.recv() => manager.on_event(event, Instant::now()),
                Some(bundle) = bundle_receiver.recv() => manager.on_bundle(&bundle),
                _ = tick.tick() => {}
            }
            manager.step(Instant::now());
        }
    }

    /// The manager, with what it receives from: the BAM path's results, the Block Engine's
    /// bundles and its connections' events.
    fn new(
        dependencies: YucaDependencies,
        runtime: Handle,
    ) -> (
        Self,
        mpsc::Receiver<BamOutboundMessage>,
        mpsc::Receiver<PacketBundle>,
        mpsc::Receiver<Event>,
    ) {
        let YucaDependencies {
            exit,
            control,
            cluster_info,
            bam_enabled,
            bam_tpu_info,
            bam_shred_receiver_addresses,
            batch_sender,
            retired,
            results_dropped,
            outbound_receiver,
            bundle_receiver,
            block_builder_fee_info,
            leader_state,
            leader_bank_slot,
        } = dependencies;
        let (events, event_receiver) = mpsc::channel(EVENT_CAPACITY);
        let now = Instant::now();
        let config = control.config();
        let manager = Self {
            exit,
            control,
            identity: cluster_info.keypair(),
            cluster_info,
            bam_enabled,
            bam_tpu_info,
            bam_shred_receiver_addresses,
            batch_sender,
            retired,
            results_dropped,
            retired_at: None,
            block_builder_fee_info,
            leader_state_source: leader_state,
            leader_bank_slot,
            runtime,
            events,
            enabled: config.enabled,
            sessions: config
                .builders
                .iter()
                .zip(config.builder_updates)
                .enumerate()
                .map(|(index, (builder, updates))| {
                    Session::new(builder.clone(), updates, index as u64, now)
                })
                .collect(),
            next_generation: config.builders.len() as u64,
            config,
            next_connection: 0,
            active: None,
            last_active: None,
            both_active: false,
            no_block_builder: false,
            tpu_from: None,
            batches: HashMap::new(),
            next_batch_id: 0,
            leader_state: None,
            leader_pending: false,
            slot_builder: None,
            deferred_slot: None,
            ingress: IngressTracker::default(),
            bundles: VecDeque::new(),
            bundle_full_mask: 0,
            next_bundle_id: 0,
            status: YucaStatus::default(),
            no_session_since: None,
            last_purge: now,
            last_metrics: now,
            metrics: Metrics::default(),
        };
        (manager, outbound_receiver, bundle_receiver, event_receiver)
    }

    fn on_event(&mut self, event: Event, now: Instant) {
        let Event {
            session: index,
            connection,
            event,
        } = event;
        let Some(session) = self.sessions.get_mut(index) else {
            return;
        };
        if session.connection.as_ref().map(|c| c.id) != Some(connection) {
            // From a connection closed since.
            return;
        }
        let name = SESSION_NAMES[index];
        match event {
            ConnectionEvent::Authenticating => {
                session.authenticating = true;
                session.metrics.connect += 1;
            }
            ConnectionEvent::Live { heart_beat, stream } => {
                let standby = heart_beat.standby;
                session.live = true;
                session.heart_beat(heart_beat);
                session.stream = Some(stream);
                // Not tried yet.
                session.stream_full = false;
                session.backoff_lg = 0;
                session.metrics.live += 1;
                info!(
                    "yuca: {name} builder {} live, {}",
                    session.builder.url,
                    if standby { "standby" } else { "active" }
                );
            }
            ConnectionEvent::HeartBeat(heart_beat) => {
                if session.standby != heart_beat.standby {
                    info!(
                        "yuca: {name} builder {} says it is {}",
                        session.builder.url,
                        if heart_beat.standby {
                            "standby"
                        } else {
                            "active"
                        }
                    );
                }
                session.heart_beat(heart_beat);
            }
            ConnectionEvent::Config(config, rtt) => {
                // Once per change: the config comes again every 5 s.
                if tpu_addrs(&config).is_none()
                    && session
                        .config
                        .as_ref()
                        .is_none_or(|(last, _)| *last != config)
                {
                    warn!(
                        "yuca: the {name} builder {} gave no usable TPU (TPU {:?}, TPU forwards \
                         {:?}): {}",
                        session.builder.url,
                        config.tpu_sock,
                        config.tpu_fwd_sock,
                        if self.tpu_from == Some(index) {
                            "it keeps the one it gave before"
                        } else {
                            "it does not build"
                        }
                    );
                }
                session.config = Some((config, now));
                session.config_ok = true;
                session.rtt = Some(Rtt::update(session.rtt, rtt));
            }
            ConnectionEvent::Batches(batches, arrival) => self.on_batches(index, batches, arrival),
            ConnectionEvent::BundleStream(stream_index, stream) => {
                if let Some(slot) = session.bundle_streams.get_mut(stream_index) {
                    *slot = Some(stream);
                }
            }
            ConnectionEvent::Closed(reason) => self.close(index, reason, now),
        }
    }

    /// Closes session `index`'s connection, if any; it reconnects after the backoff, or at once
    /// for a switch of identity or a command.
    fn close(&mut self, index: usize, reason: DisconnectReason, now: Instant) {
        let session = &mut self.sessions[index];
        if session.connection.take().is_none() {
            return;
        }
        let name = SESSION_NAMES[index];
        session.metrics.disconnect += 1;
        session.metrics.disconnect_reason[reason as usize] += 1;
        if session.live {
            session.metrics.stream_down += 1;
        }
        session.rtt = None;
        session.last_heart_beat = None;
        session.authenticating = false;
        session.live = false;
        session.standby = false;
        session.config_ok = false;
        session.stream = None;
        session.bundle_streams = Default::default();
        if reason.backs_off() {
            let wait = BACKOFF * (1 << session.backoff_lg);
            let jitter = rand::rng().random_range(Duration::ZERO..wait / 2);
            session.backoff_until = now + wait / 2 + jitter;
            session.backoff_lg = (session.backoff_lg + 1).min(BACKOFF_LG_MAX);
            warn!(
                "yuca: disconnected from the {name} builder {}: {}; reconnecting in {:?}",
                session.builder.url,
                reason.name(),
                session.backoff_until - now
            );
        } else {
            session.backoff_until = now;
            info!(
                "yuca: disconnected from the {name} builder {}: {}",
                session.builder.url,
                reason.name()
            );
        }
        // A batch is answered only on the connection it came on.
        self.new_generation(index);
    }

    /// Drops what session `index` is owed: its queued results now, its batches' results when
    /// they come. A session without a connection is owed nothing: its batches came on one.
    fn new_generation(&mut self, index: usize) {
        let session = &mut self.sessions[index];
        session.generation = self.next_generation;
        self.next_generation += 1;
        self.metrics.result_dropped_stale += session.results.len() as u64;
        session.results.clear();
    }

    fn step(&mut self, now: Instant) {
        if self.cluster_info.id() != self.identity.pubkey() {
            self.switch_identity(self.cluster_info.keypair(), now);
        }
        for index in 0..self.sessions.len() {
            if self.sessions[index]
                .connection
                .as_ref()
                .is_some_and(Connection::gone)
            {
                self.close(index, DisconnectReason::Gone, now);
            }
        }
        self.follow_config(now);
        self.connect(now);
        self.refresh_active(now);
        self.poll_leader_state(now);
        for index in 0..self.sessions.len() {
            self.send_results(index);
        }
        self.send_bundles();
        self.drive_bam(now);
        self.publish_status();
        self.housekeeping(now);
    }

    /// set-identity: both sessions closed and redone with the new identity at once, no switch
    /// counted on the way; the leader state, a slot of the old identity, and the results owed to
    /// the old identity are dropped.
    fn switch_identity(&mut self, identity: Arc<Keypair>, now: Instant) {
        info!(
            "yuca: identity switched to {}, reconnecting",
            identity.pubkey()
        );
        self.identity = identity;
        for index in 0..self.sessions.len() {
            self.close(index, DisconnectReason::Keyswitch, now);
            // One closed before, waiting out a backoff, connects at once too.
            let session = &mut self.sessions[index];
            session.backoff_lg = 0;
            session.backoff_until = now;
        }
        self.leader_state = None;
        self.leader_pending = false;
        self.disown_slot(now);
    }

    /// Follows the admin RPC: a builder set (moved, added, or the same address again) closes its
    /// session and connects at once, a new builder with no config;
    /// `--disable` closes both, drops what they are owed and the bundles waiting; `--enable`
    /// connects both at once.
    fn follow_config(&mut self, now: Instant) {
        let config = self.control.config();
        if Arc::ptr_eq(&config, &self.config) {
            return;
        }
        if !config.enabled && self.enabled {
            // First, so closing one session never makes the other active.
            self.enabled = false;
            for index in 0..self.sessions.len() {
                self.close(index, DisconnectReason::Control, now);
            }
            self.metrics.bundle_dropped_no_session += self.bundles.len() as u64;
            self.bundles.clear();
            info!("yuca: disabled; the block and the TPU are this validator's own");
        }
        for (index, (builder, updates)) in config
            .builders
            .iter()
            .zip(config.builder_updates)
            .enumerate()
        {
            if index == self.sessions.len() {
                info!(
                    "yuca: {} builder {} added",
                    SESSION_NAMES[index], builder.url
                );
                let generation = self.next_generation;
                self.next_generation += 1;
                self.sessions
                    .push(Session::new(builder.clone(), updates, generation, now));
                continue;
            }
            if self.sessions[index].builder_updates == updates {
                continue;
            }
            let moved = self.sessions[index].builder.addr != builder.addr;
            info!(
                "yuca: {} builder set to {}{}",
                SESSION_NAMES[index],
                builder.url,
                if moved {
                    ""
                } else {
                    ", unchanged, reconnecting"
                }
            );
            self.close(index, DisconnectReason::Control, now);
            let session = &mut self.sessions[index];
            session.builder = builder.clone();
            session.builder_updates = updates;
            session.backoff_lg = 0;
            session.backoff_until = now;
            if moved {
                session.config = None;
                if self.tpu_from == Some(index) {
                    self.tpu_from = None;
                }
            }
        }
        if config.enabled && !self.enabled {
            self.enabled = true;
            for session in &mut self.sessions {
                session.backoff_lg = 0;
                session.backoff_until = now;
            }
            info!("yuca: enabled, connecting");
        }
        self.config = config;
    }

    fn connect(&mut self, now: Instant) {
        if !self.enabled {
            return;
        }
        for (index, session) in self.sessions.iter_mut().enumerate() {
            if session.connection.is_some() || now < session.backoff_until {
                continue;
            }
            self.next_connection += 1;
            session.connection = Some(Connection::spawn(
                &self.runtime,
                index,
                self.next_connection,
                &session.builder,
                self.config.bundle_streams,
                self.identity.clone(),
                self.cluster_info.clone(),
                self.events.clone(),
                session.counters.clone(),
            ));
        }
    }

    /// Whether session `index` has a TPU for the BAM path: its config's, or the one it gave
    /// before.
    fn has_tpu(&self, index: usize) -> bool {
        self.tpu_from == Some(index)
            || self.sessions[index]
                .current_config()
                .and_then(tpu_addrs)
                .is_some()
    }

    /// The active session: the first healthy one not standby with a TPU, none while disabled or
    /// without a block builder.
    fn refresh_active(&mut self, now: Instant) {
        // The BAM path holds every batch of a slot until the tip crank, which needs the block
        // builder the Block Engine reports: a builder taking the block before would leave it empty.
        let no_block_builder =
            self.enabled && self.block_builder_fee_info.load().block_builder == Pubkey::default();
        if no_block_builder != self.no_block_builder {
            self.no_block_builder = no_block_builder;
            if no_block_builder {
                warn!(
                    "yuca: no block builder from the Block Engine: the tip crank cannot run, so \
                     no builder takes the block"
                );
            } else {
                info!("yuca: the Block Engine reported a block builder");
            }
        }
        let mut building = self
            .sessions
            .iter()
            .enumerate()
            .filter(|(index, session)| {
                // Without a TPU the BAM path stays this validator's: such a builder never builds.
                self.enabled
                    && !no_block_builder
                    && session.healthy()
                    && !session.standby
                    && self.has_tpu(*index)
            })
            .map(|(index, _)| index);
        let next = building.next();
        let both_active = building.next().is_some();
        if both_active && !self.both_active {
            self.metrics.both_active += 1;
            warn!("yuca: both builders say they build; building with the primary");
        }
        self.both_active = both_active;

        if next == self.active {
            return;
        }
        match (self.active, next) {
            (None, Some(_)) => self.metrics.healthy_up += 1,
            (Some(_), None) => self.metrics.healthy_down += 1,
            _ => {}
        }
        let previous = self.active;
        self.active = next;
        // The slot under way is no builder's any more: the next one gets the next slot.
        self.disown_slot(now);
        if let Some(previous) = previous {
            // What the builder before handed to the BAM path and has not started would run among
            // the next builder's batches, which never saw it, or after the hand-back: dropped
            // unanswered, as the Firedancer client retires them at any release.
            self.retired.retire_before(self.next_batch_id);
            self.retired_at = Some(now);
            info!(
                "yuca: the {} builder no longer builds: the batches before id {} not yet running \
                 are dropped unanswered",
                SESSION_NAMES[previous], self.next_batch_id
            );
        }
        let Some(next) = next else {
            warn!("yuca: no active builder");
            return;
        };
        if self.last_active.is_some_and(|last| last != next) {
            self.metrics.active_switch += 1;
        }
        self.last_active = Some(next);
        info!(
            "yuca: building with the {} builder {}, from the next leader slot",
            SESSION_NAMES[next], self.sessions[next].builder.url
        );
    }

    /// The leader slot under way is no builder's any more.
    fn disown_slot(&mut self, now: Instant) {
        if let Some((slot, builder)) = &mut self.slot_builder {
            *builder = None;
            self.ingress.disown(*slot, now);
        }
    }

    fn poll_leader_state(&mut self, now: Instant) {
        if let Some(state) = (self.leader_state_source)(now) {
            if self.slot_builder.is_none_or(|(slot, _)| slot != state.slot) {
                let owned = self.bam_state() == BamConnectionState::Connected;
                self.slot_builder = Some((state.slot, self.active.filter(|_| owned)));
            }
            if self.leader_pending && self.leader_state != Some(state) {
                self.metrics.leader_state_replaced += 1;
            }
            self.leader_state = Some(state);
            self.leader_pending = true;
            let owned = self
                .slot_builder
                .is_some_and(|(_, builder)| builder.is_some());
            self.ingress.leader(state.slot, state.slot_end, owned);
            match self.send_leader_state(now) {
                LeaderStateOutcome::Sent | LeaderStateOutcome::Expired => {}
                LeaderStateOutcome::NoStream => self.metrics.leader_state_no_stream += 1,
                LeaderStateOutcome::Blocked => self.metrics.leader_state_blocked += 1,
            }
        } else if self.leader_pending {
            // Counted when the state came; it waits for a stream.
            self.send_leader_state(now);
        }
    }

    /// Sends the kept leader state to the session its slot belongs to, its `slot_remaining_ns`
    /// measured now. One that cannot go now stays pending; one whose slot is over is dropped.
    fn send_leader_state(&mut self, now: Instant) -> LeaderStateOutcome {
        let Some(state) = self.leader_state else {
            self.leader_pending = false;
            return LeaderStateOutcome::Expired;
        };
        let Some(leader_state) = leader_state_to_yuca(&state, now) else {
            self.metrics.leader_state_expired += 1;
            self.leader_state = None;
            self.leader_pending = false;
            return LeaderStateOutcome::Expired;
        };
        let Some(stream) = self
            .slot_builder
            .and_then(|(_, builder)| builder)
            .and_then(|index| self.sessions[index].stream.as_ref())
        else {
            return LeaderStateOutcome::NoStream;
        };
        let message = SchedulerMessage {
            versioned_msg: Some(VersionedMsg::V0(SchedulerMessageV0 {
                msg: Some(Msg::LeaderState(leader_state)),
            })),
        };
        if stream.try_send(message).is_err() {
            return LeaderStateOutcome::Blocked;
        }
        self.metrics.leader_state_sent += 1;
        self.leader_pending = false;
        LeaderStateOutcome::Sent
    }

    fn on_batches(&mut self, index: usize, batches: MultipleAtomicTxnBatch, arrival: Instant) {
        self.metrics.batch_message_rx += 1;
        let count = batches.batches.len();
        if count > MAX_BATCHES_PER_MESSAGE {
            warn!(
                "yuca: dropping a message of {count} batches from the {} builder: over \
                 {MAX_BATCHES_PER_MESSAGE}",
                SESSION_NAMES[index]
            );
            self.metrics.batch_message_malformed += 1;
            return;
        }
        // Not the active builder: its slot is over as far as it goes. The active one before the
        // takeover (the Block Engine drain): never ran, the builder sends it again.
        let refusal = if self.active != Some(index) {
            self.metrics.batch_not_active += count as u64;
            Some(Refusal::NotActive)
        } else if self.bam_state() != BamConnectionState::Connected {
            self.metrics.batch_not_owned += count as u64;
            Some(Refusal::NotOwned)
        } else {
            None
        };
        if let Some(refusal) = refusal {
            for batch in &batches.batches {
                self.answer(index, batch.seq_id, refusal, arrival);
            }
            return;
        }

        let generation = self.sessions[index].generation;
        let mut ids = Vec::with_capacity(count);
        let batches = batches_to_bam(batches, |batch| {
            let id = loop {
                let id = self.next_batch_id;
                self.next_batch_id = self.next_batch_id.wrapping_add(1);
                if !self.batches.contains_key(&id) {
                    break id;
                }
            };
            self.batches.insert(
                id,
                BatchOwner {
                    session: index,
                    generation,
                    seq_id: batch.seq_id,
                    arrival,
                },
            );
            ids.push(id);
            id
        });
        // At most MAX_BATCHES_PER_MESSAGE, checked above.
        let ingress: ArrayVec<(Slot, u64), MAX_BATCHES_PER_MESSAGE> = batches
            .batches
            .iter()
            .map(|batch| (batch.max_schedule_slot, batch.packets.len() as u64))
            .collect();
        if self.batch_sender.try_send(batches).is_ok() {
            self.metrics.batch_forwarded += count as u64;
            for (slot, txns) in ingress {
                self.metrics.txn_forwarded += txns;
                self.ingress.batch(slot, arrival, txns);
            }
            return;
        }
        // Never ran.
        self.metrics.batch_no_room += count as u64;
        for id in ids {
            if let Some(owner) = self.batches.remove(&id) {
                self.answer(index, owner.seq_id, Refusal::NoRoom, arrival);
            }
        }
    }

    /// Answers a batch of session `index` that never ran.
    fn answer(&mut self, index: usize, seq_id: u32, refusal: Refusal, arrival: Instant) {
        let result = AtomicTxnBatchResult {
            seq_id,
            result: Some(atomic_txn_batch_result::Result::NotCommitted(
                NotCommitted {
                    reason: Some(not_committed::Reason::SchedulingError(
                        refusal.error() as i32
                    )),
                },
            )),
            // Stamped as it goes out.
            leader_residence_us: 0,
        };
        self.queue_result(index, result, Some(refusal), arrival);
    }

    fn queue_result(
        &mut self,
        index: usize,
        result: AtomicTxnBatchResult,
        refusal: Option<Refusal>,
        arrival: Instant,
    ) {
        let session = &mut self.sessions[index];
        if session.results.len() < MAX_RESULTS_QUEUED {
            session.results.push_back((result, refusal, arrival));
            return;
        }
        self.metrics.result_dropped_full += 1;
        // The builder reads too slowly and would build on without this batch's outcome. Closing the
        // session stops it building, as any disconnect does. A stream is there only while live.
        if session.stream_full
            && session
                .stream
                .as_ref()
                .is_some_and(|stream| !stream.is_closed())
        {
            warn!(
                "yuca: result dropped with stream active: the {} builder {} left its stream full \
                 with {MAX_RESULTS_QUEUED} results waiting; closing the session",
                SESSION_NAMES[index], session.builder.url
            );
            self.close(index, DisconnectReason::ResultDropped, Instant::now());
        }
    }

    fn on_outbound(&mut self, message: BamOutboundMessage) {
        // Nothing but BamManager sends a leader state.
        let BamOutboundMessage::AtomicTxnBatchResult(result) = message else {
            return;
        };
        let Some(owner) = self.batches.remove(&result.seq_id) else {
            self.metrics.result_dropped_unknown += 1;
            return;
        };
        if self.sessions[owner.session].generation != owner.generation {
            self.metrics.result_dropped_stale += 1;
            return;
        }
        // The residence is stamped as the result goes out.
        let result = result_to_yuca(result, owner.seq_id, 0);
        self.queue_result(owner.session, result, None, owner.arrival);
    }

    /// Up to [`MAX_RESULTS_PER_MESSAGE`] results a message, each message sent only if the stream
    /// takes it now. A result's residence runs to here: the wait in the queue is the leader's, not
    /// the network's.
    fn send_results(&mut self, index: usize) {
        let session = &mut self.sessions[index];
        while !session.results.is_empty() {
            let permit = match session.stream.as_ref().map(mpsc::Sender::try_reserve) {
                Some(Ok(permit)) => {
                    session.stream_full = false;
                    permit
                }
                Some(Err(error)) => {
                    session.stream_full = matches!(error, TrySendError::Full(()));
                    self.metrics.result_message_blocked += 1;
                    return;
                }
                None => return,
            };
            let count = session.results.len().min(MAX_RESULTS_PER_MESSAGE);
            let now = Instant::now();
            let results: Vec<_> = session
                .results
                .drain(..count)
                .map(|(mut result, refusal, arrival)| {
                    result.leader_residence_us = residence_us(arrival, now);
                    self.metrics.count_result(&result, refusal);
                    result
                })
                .collect();
            permit.send(SchedulerMessage {
                versioned_msg: Some(VersionedMsg::V0(SchedulerMessageV0 {
                    msg: Some(Msg::MultipleAtomicTxnBatchResult(
                        MultipleAtomicTxnBatchResult { results },
                    )),
                })),
            });
            self.metrics.result_message += 1;
        }
    }

    /// The session bundles go to: the active one, live.
    fn bundle_session(&self) -> Option<usize> {
        self.active
            .filter(|&index| self.sessions[index].live && self.sessions[index].stream.is_some())
    }

    fn on_bundle(&mut self, bundle: &PacketBundle) {
        let fee_info = self.block_builder_fee_info.load();
        let bundle = match forwarded_bundle(bundle, self.next_bundle_id, &fee_info) {
            Ok(bundle) => bundle,
            Err(reason) => {
                *match reason {
                    BundleDrop::PacketCount => &mut self.metrics.bundle_dropped_packet_count,
                    BundleDrop::Discarded => &mut self.metrics.bundle_dropped_discarded,
                    BundleDrop::Oversized => &mut self.metrics.bundle_dropped_oversized,
                } += 1;
                return;
            }
        };
        self.next_bundle_id += 1;
        if self.bundle_session().is_none() {
            self.metrics.bundle_dropped_no_session += 1;
            return;
        }
        if self.bundles.len() == MAX_BUNDLES_QUEUED {
            self.bundles.pop_front();
            self.bundle_full_mask = 0;
            self.metrics.bundle_dropped_queue_full += 1;
        }
        self.bundles.push_back(bundle);
    }

    /// Writes the queue in order to the active session's bundle streams, the head each time on the
    /// next stream, round robin, that takes it now. A full stream is skipped, counted once per
    /// bundle; one that closed is forgotten until the connection opens it again.
    fn send_bundles(&mut self) {
        let Some(index) = self.bundle_session() else {
            return;
        };
        let session = &mut self.sessions[index];
        'queue: while !self.bundles.is_empty() {
            for k in 0..MAX_YUCA_BUNDLE_STREAMS {
                let stream_index = (session.bundle_next + k) % MAX_YUCA_BUNDLE_STREAMS;
                let Some(stream) = &session.bundle_streams[stream_index] else {
                    continue;
                };
                match stream.try_reserve() {
                    Ok(permit) => {
                        let bundle = self.bundles.pop_front().expect("bundles is not empty");
                        permit.send(ForwardBundlesMessage {
                            msg: Some(forward_bundles_message::Msg::ForwardedBundle(bundle)),
                        });
                        self.metrics.bundle_sent[stream_index] += 1;
                        self.bundle_full_mask = 0;
                        session.bundle_next = stream_index + 1;
                        continue 'queue;
                    }
                    Err(TrySendError::Full(())) => {
                        let bit = 1 << stream_index;
                        if self.bundle_full_mask & bit == 0 {
                            self.bundle_full_mask |= bit;
                            self.metrics.bundle_stream_full[stream_index] += 1;
                        }
                    }
                    Err(TrySendError::Closed(())) => {}
                }
                if session.bundle_streams[stream_index]
                    .as_ref()
                    .is_some_and(mpsc::Sender::is_closed)
                {
                    session.bundle_streams[stream_index] = None;
                }
            }
            return;
        }
    }

    /// The BAM path follows the active session: the drain then `Connected` with its TPU and
    /// shred receivers, or `Disconnected`. A leader slot whose bank is open while the stock path
    /// holds the block is the stock path's to its end: a takeover waits for it to close.
    fn drive_bam(&mut self, now: Instant) {
        // Read just before `Connected` may be stored below: a bank that opens in between, a
        // few microseconds, is taken over as it opens.
        let stock_slot = if self.bam_state() == BamConnectionState::Connected {
            None
        } else {
            (self.leader_bank_slot)()
        };
        if let Some(slot) = stock_slot {
            // No builder's, its first leader state included: under Alpenglow that comes once
            // atomic batches are enabled, the bank open since the optimistic parent.
            self.slot_builder = Some((slot, None));
            self.ingress.disown(slot, now);
        }
        let target = self.active.and_then(|index| {
            let config = self.sessions[index].current_config()?;
            // A config without a valid TPU keeps the TPU that session gave before, if any.
            match tpu_addrs(config) {
                Some(tpu) => Some((index, Some(tpu), config)),
                None if self.tpu_from == Some(index) => Some((index, None, config)),
                None => None,
            }
        });
        let Some((index, tpu, config)) = target else {
            self.set_bam_state(None);
            return;
        };
        if let Some(slot) = stock_slot {
            if self.deferred_slot != Some(slot) {
                self.deferred_slot = Some(slot);
                self.metrics.takeover_deferred += 1;
            }
            self.set_bam_state(None);
            return;
        }
        let shreds = shred_addrs(config);
        if let Some(tpu) = tpu {
            if **self.bam_tpu_info.load() != Some(tpu) {
                info!(
                    "yuca: TPU {} and TPU forwards {} of the {} builder",
                    tpu.0, tpu.1, SESSION_NAMES[index]
                );
                self.bam_tpu_info.store(Arc::new(Some(tpu)));
            }
            self.tpu_from = Some(index);
        }
        self.set_bam_state(Some(shreds));
    }

    fn bam_state(&self) -> BamConnectionState {
        BamConnectionState::from_u8(self.bam_enabled.load(Ordering::Acquire))
    }

    /// `Some(shred receivers)`: the builder owns the block; `None`: this validator does.
    fn set_bam_state(&mut self, shreds: Option<ShredReceiverAddresses>) {
        let state = self.bam_state();
        let next = match (&shreds, state) {
            (None, BamConnectionState::Disconnected) => None,
            (None, _) => {
                if state == BamConnectionState::Connected {
                    self.metrics.release += 1;
                }
                Some(BamConnectionState::Disconnected)
            }
            (Some(_), BamConnectionState::Disconnected | BamConnectionState::Connecting) => {
                // The bundle stage drops the Block Engine bundles, then says so.
                Some(BamConnectionState::DrainingBlockEngine)
            }
            (Some(_), BamConnectionState::BlockEngineDrained) => {
                self.metrics.takeover += 1;
                Some(BamConnectionState::Connected)
            }
            (Some(_), _) => None,
        };
        if let Some(next) = next {
            self.bam_enabled.store(next as u8, Ordering::Release);
        }
        let shreds = shreds.unwrap_or_default();
        if **self.bam_shred_receiver_addresses.load() != shreds {
            info!("yuca: shred receivers {shreds:?}");
            self.bam_shred_receiver_addresses.store(Arc::new(shreds));
        }
    }

    fn publish_status(&mut self) {
        let mut status = YucaStatus {
            active: self.active,
            ..YucaStatus::default()
        };
        for (status, session) in status.sessions.iter_mut().zip(&self.sessions) {
            *status = YucaSessionStatus {
                state: session.state(),
                standby: session.standby,
            };
        }
        if status != self.status {
            self.control.set_status(status.clone());
            self.status = status;
        }
    }

    fn housekeeping(&mut self, now: Instant) {
        self.ingress.poll(now);

        if now.duration_since(self.last_purge) >= BATCH_ID_TTL {
            self.last_purge = now;
            self.batches
                .retain(|_, owner| now.duration_since(owner.arrival) < BATCH_ID_TTL);
        }
        // The retired batches are gone by now: none outlives its slot.
        if self
            .retired_at
            .is_some_and(|at| now.duration_since(at) >= BATCH_ID_TTL)
        {
            self.retired.clear();
            self.retired_at = None;
        }

        if !self.enabled || self.sessions.iter().any(Session::healthy) {
            self.no_session_since = None;
        } else {
            let since = *self.no_session_since.get_or_insert(now);
            if now.duration_since(since) >= NO_SESSION_WARN_INTERVAL {
                warn!(
                    "yuca: no builder session in the last {} seconds",
                    NO_SESSION_WARN_INTERVAL.as_secs()
                );
                self.no_session_since = Some(now);
            }
        }

        if now.duration_since(self.last_metrics) >= METRICS_INTERVAL {
            self.last_metrics = now;
            self.report_metrics(now);
        }
    }

    fn report_metrics(&mut self, now: Instant) {
        let m = std::mem::take(&mut self.metrics);
        let bam_state = BamConnectionState::from_u8(self.bam_enabled.load(Ordering::Relaxed));
        datapoint_info!(
            "yuca_client",
            ("enabled", self.enabled, bool),
            ("healthy", self.active.is_some(), bool),
            ("active", self.active.map_or(-1, |index| index as i64), i64),
            ("bam_state", bam_state as u8, i64),
            (
                "block_owned",
                bam_state == BamConnectionState::Connected,
                bool
            ),
            ("active_switch", m.active_switch, i64),
            ("both_active", m.both_active, i64),
            ("healthy_up", m.healthy_up, i64),
            ("healthy_down", m.healthy_down, i64),
            ("takeover", m.takeover, i64),
            ("takeover_deferred", m.takeover_deferred, i64),
            ("release", m.release, i64),
            (
                "shred_receivers",
                self.bam_shred_receiver_addresses.load().len(),
                i64
            ),
        );
        let leader_state = self.leader_state;
        datapoint_info!(
            "yuca_client-leader_state",
            ("sent", m.leader_state_sent, i64),
            ("replaced", m.leader_state_replaced, i64),
            ("expired", m.leader_state_expired, i64),
            ("no_stream", m.leader_state_no_stream, i64),
            ("blocked", m.leader_state_blocked, i64),
            ("slot", leader_state.map(|state| state.slot as i64), Option<i64>),
            ("tick", leader_state.map(|state| state.tick as i64), Option<i64>),
            (
                "slot_end_ns",
                leader_state.map(|state| wallclock_ns(state.slot_end, now)),
                Option<i64>
            ),
        );
        let ingress = self.ingress.take_counts();
        datapoint_info!(
            "yuca_client-batch",
            ("message_rx", m.batch_message_rx, i64),
            ("message_malformed", m.batch_message_malformed, i64),
            ("forwarded", m.batch_forwarded, i64),
            ("txn_forwarded", m.txn_forwarded, i64),
            ("not_active", m.batch_not_active, i64),
            ("not_owned", m.batch_not_owned, i64),
            ("no_room", m.batch_no_room, i64),
            ("retired", self.retired.take_dropped(), i64),
            ("tracked", self.batches.len(), i64),
            ("pending", self.batch_sender.len(), i64),
            ("slot_no_ingress", ingress.slot_no_ingress, i64),
            ("slot_first_before_end", ingress.slot_first_before_end, i64),
            ("slot_first_after_end", ingress.slot_first_after_end, i64),
            ("slot_unknown_end", ingress.slot_unknown_end, i64),
            ("txn_before_end", ingress.txn_before_end, i64),
            ("txn_after_end", ingress.txn_after_end, i64),
            ("txn_unknown_end", ingress.txn_unknown_end, i64),
            ("healthy_slot_fresh", ingress.healthy_slot_fresh, i64),
            ("healthy_slot_no_fresh", ingress.healthy_slot_no_fresh, i64),
            (
                "current_ingress",
                self.ingress.current(leader_state.map(|state| state.slot)),
                String
            ),
        );
        datapoint_info!(
            "yuca_client-result",
            ("committed", m.result_committed, i64),
            ("transaction_error", m.result_transaction_error, i64),
            ("scheduling_error", m.result_scheduling_error, i64),
            ("poh_timeout", m.result_poh_timeout, i64),
            (
                "outside_leader_slot_bam",
                m.result_outside_leader_slot_bam,
                i64
            ),
            ("container_full_bam", m.result_container_full_bam, i64),
            (
                "outside_leader_slot_not_active",
                m.result_outside_leader_slot_not_active,
                i64
            ),
            (
                "container_full_not_owned",
                m.result_container_full_not_owned,
                i64
            ),
            (
                "container_full_no_room",
                m.result_container_full_no_room,
                i64
            ),
            ("deserialization", m.result_deserialization, i64),
            ("generic", m.result_generic, i64),
            ("message", m.result_message, i64),
            ("message_blocked", m.result_message_blocked, i64),
            ("dropped_stale", m.result_dropped_stale, i64),
            ("dropped_unknown", m.result_dropped_unknown, i64),
            ("dropped_full", m.result_dropped_full, i64),
            (
                "dropped_outbound",
                self.results_dropped.swap(0, Ordering::Relaxed),
                i64
            ),
        );
        datapoint_info!(
            "yuca_client-bundle",
            ("dropped_packet_count", m.bundle_dropped_packet_count, i64),
            ("dropped_discarded", m.bundle_dropped_discarded, i64),
            ("dropped_oversized", m.bundle_dropped_oversized, i64),
            ("dropped_no_session", m.bundle_dropped_no_session, i64),
            ("dropped_queue_full", m.bundle_dropped_queue_full, i64),
            ("queued", self.bundles.len(), i64),
        );
        for (index, session) in self.sessions.iter_mut().enumerate() {
            let name = SESSION_NAMES[index];
            let role = match (
                session.healthy(),
                self.active == Some(index),
                session.standby,
            ) {
                (false, ..) => "down",
                (true, true, _) => "active",
                (true, false, true) => "standby",
                (true, false, false) => "idle",
            };
            let state = match session.state() {
                YucaSessionState::Disconnected => "disconnected",
                YucaSessionState::Connecting => "connecting",
                YucaSessionState::Authenticating => "authenticating",
                YucaSessionState::Live => "live",
                YucaSessionState::Healthy => "healthy",
            };
            let counters = &session.counters;
            let take = |counter: &std::sync::atomic::AtomicU64| counter.swap(0, Ordering::Relaxed);
            let metrics = std::mem::take(&mut session.metrics);
            let rtt_us = |pick: fn(&Rtt) -> Duration| {
                session.rtt.as_ref().map(|rtt| pick(rtt).as_micros() as i64)
            };
            let delay = Percentiles::of(&session.heartbeat_delay_us);
            let gap = Percentiles::of(&session.heartbeat_gap_us);
            datapoint_info!(
                "yuca_client-session",
                "session" => name,
                ("state", state, String),
                ("role", role, String),
                ("connect", metrics.connect, i64),
                ("disconnect", metrics.disconnect, i64),
                ("live", metrics.live, i64),
                ("stream_down", metrics.stream_down, i64),
                (
                    "config_age_ms",
                    session
                        .config
                        .as_ref()
                        .map(|(_, at)| now.duration_since(*at).as_millis() as i64),
                    Option<i64>
                ),
                ("rtt_sample_us", rtt_us(|rtt| rtt.sample), Option<i64>),
                ("rtt_smoothed_us", rtt_us(|rtt| rtt.smoothed), Option<i64>),
                ("rtt_deviation_us", rtt_us(|rtt| rtt.deviation), Option<i64>),
                ("heartbeat_delay_us_p50", delay.p50, Option<i64>),
                ("heartbeat_delay_us_p90", delay.p90, Option<i64>),
                ("heartbeat_delay_us_p99", delay.p99, Option<i64>),
                ("heartbeat_delay_us_max", delay.max, Option<i64>),
                ("heartbeat_gap_us_p50", gap.p50, Option<i64>),
                ("heartbeat_gap_us_p90", gap.p90, Option<i64>),
                ("heartbeat_gap_us_p99", gap.p99, Option<i64>),
                ("heartbeat_gap_us_max", gap.max, Option<i64>),
                ("results_queued", session.results.len(), i64),
                (
                    "scheduler_queued",
                    session
                        .stream
                        .as_ref()
                        .map_or(0, |stream| stream.max_capacity() - stream.capacity()),
                    i64
                ),
                ("heartbeat_rx", take(&counters.heartbeat_rx), i64),
                ("heartbeat_tx_ok", take(&counters.heartbeat_tx_ok), i64),
                ("heartbeat_tx_fail", take(&counters.heartbeat_tx_fail), i64),
                ("pong_tx_ok", take(&counters.pong_tx_ok), i64),
                ("pong_tx_fail", take(&counters.pong_tx_fail), i64),
                ("config_ok", take(&counters.config_ok), i64),
                ("config_fail", take(&counters.config_fail), i64),
                ("malformed", take(&counters.malformed), i64),
                ("grpc_tx_bytes", take(&counters.grpc_tx_bytes), i64),
                ("grpc_rx_bytes", take(&counters.grpc_rx_bytes), i64),
                ("grpc_request", take(&counters.grpc_request), i64),
            );
            session.heartbeat_delay_us.clear();
            session.heartbeat_gap_us.clear();
            let mut point = DataPoint::new("yuca_client-disconnect");
            point.add_tag("session", name);
            for reason in DisconnectReason::ALL {
                point.add_field_i64(
                    reason.name(),
                    metrics.disconnect_reason[reason as usize] as i64,
                );
            }
            solana_metrics::submit(point, log::Level::Info);
        }
        let active_streams = self
            .active
            .map(|index| &self.sessions[index].bundle_streams);
        for stream_index in 0..self.config.bundle_streams {
            let (mut opened, mut ended) = (0, 0);
            for session in &self.sessions {
                let counters = &session.counters;
                opened += counters.bundle_stream_opened[stream_index].swap(0, Ordering::Relaxed);
                ended += counters.bundle_stream_ended[stream_index].swap(0, Ordering::Relaxed);
            }
            datapoint_info!(
                "yuca_client-bundle_stream",
                "stream" => BUNDLE_STREAM_NAMES[stream_index],
                ("opened", opened, i64),
                ("ended", ended, i64),
                ("sent", m.bundle_sent[stream_index], i64),
                ("full", m.bundle_stream_full[stream_index], i64),
                (
                    "active",
                    active_streams.is_some_and(|streams| streams[stream_index]
                        .as_ref()
                        .is_some_and(|stream| !stream.is_closed())),
                    bool
                ),
            );
        }
    }
}

/// The histograms' max: a minute in microseconds.
const HISTOGRAM_MAX: u64 = 60_000_000;

/// 100 buckets per power of two up to [`HISTOGRAM_MAX`]: 16 KiB.
fn histogram() -> Histogram {
    Histogram::configure()
        .precision(2)
        .max_value(HISTOGRAM_MAX)
        .build()
        .expect("yuca: a histogram with no memory limit builds")
}

/// A value over the max counts as the max: one the histogram missed would fail the percentiles.
fn record(histogram: &mut Histogram, value: u64) {
    let _ = histogram.increment(value.min(HISTOGRAM_MAX));
}

/// What a histogram reports, `None` if it is empty.
struct Percentiles {
    p50: Option<i64>,
    p90: Option<i64>,
    p99: Option<i64>,
    max: Option<i64>,
}

impl Percentiles {
    fn of(histogram: &Histogram) -> Self {
        let some = |value: Result<u64, _>| {
            (histogram.entries() > 0)
                .then_some(value.ok())
                .flatten()
                .map(|value| value as i64)
        };
        Self {
            p50: some(histogram.percentile(50.0)),
            p90: some(histogram.percentile(90.0)),
            p99: some(histogram.percentile(99.0)),
            max: some(histogram.maximum()),
        }
    }
}

/// `at`, an instant measured against `now`, on the wall clock, in nanoseconds since the epoch.
fn wallclock_ns(at: Instant, now: Instant) -> i64 {
    let wall = SystemTime::now()
        .duration_since(SystemTime::UNIX_EPOCH)
        .map_or(0, |since| since.as_nanos() as i64);
    match at.checked_duration_since(now) {
        Some(ahead) => wall.saturating_add(ahead.as_nanos() as i64),
        None => wall.saturating_sub(now.duration_since(at).as_nanos() as i64),
    }
}

fn residence_us(arrival: Instant, now: Instant) -> u32 {
    u32::try_from(now.saturating_duration_since(arrival).as_micros()).unwrap_or(u32::MAX)
}

#[cfg(test)]
mod tests {
    use {
        super::*, solana_gossip::contact_info::ContactInfo, solana_net_utils::SocketAddrSpace,
        solana_time_utils::timestamp,
    };

    const MS: Duration = Duration::from_millis(1);

    /// What a manager receives from, held so nothing it sends to fails.
    type Receivers = (
        mpsc::Receiver<BamOutboundMessage>,
        mpsc::Receiver<PacketBundle>,
        mpsc::Receiver<Event>,
        crossbeam_channel::Receiver<bam_types::MultipleAtomicTxnBatch>,
        mpsc::Sender<BamOutboundMessage>,
        mpsc::Sender<PacketBundle>,
    );

    /// A manager with one session, its connection spawned to a port nobody listens on: its
    /// events are never read, the test makes them.
    fn new_manager() -> (Manager, Receivers) {
        let identity = Keypair::new();
        let cluster_info = Arc::new(ClusterInfo::new(
            ContactInfo::new_localhost(&identity.pubkey(), timestamp()),
            Arc::new(identity),
            SocketAddrSpace::Unspecified,
        ));
        let (batch_sender, batches) = crossbeam_channel::unbounded();
        let (outbound, outbound_receiver) = mpsc::channel(1);
        let (bundles, bundle_receiver) = mpsc::channel(1);
        let (mut manager, outbound_receiver, bundle_receiver, event_receiver) = Manager::new(
            YucaDependencies {
                exit: Arc::default(),
                control: Arc::new(YucaControl::new(YucaConfig::parse("127.0.0.1:1").unwrap())),
                cluster_info,
                bam_enabled: Arc::default(),
                bam_tpu_info: Arc::new(ArcSwap::from_pointee(None)),
                bam_shred_receiver_addresses: Arc::new(ArcSwap::from_pointee(
                    ShredReceiverAddresses::new(),
                )),
                batch_sender,
                retired: Arc::default(),
                results_dropped: Arc::default(),
                outbound_receiver,
                bundle_receiver,
                block_builder_fee_info: Arc::new(ArcSwap::from_pointee(
                    BlockBuilderFeeInfo::default(),
                )),
                leader_state: Box::new(|_| None),
                leader_bank_slot: Box::new(|| None),
            },
            Handle::current(),
        );
        manager.connect(Instant::now());
        let receivers = (
            outbound_receiver,
            bundle_receiver,
            event_receiver,
            batches,
            outbound,
            bundles,
        );
        (manager, receivers)
    }

    fn connection_event(manager: &mut Manager, event: ConnectionEvent) {
        let connection = manager.sessions[0].connection.as_ref().unwrap().id;
        manager.on_event(
            Event {
                session: 0,
                connection,
                event,
            },
            Instant::now(),
        );
    }

    /// Session 0 goes live on a scheduler stream of `capacity` messages, full if `full`.
    fn live(
        manager: &mut Manager,
        capacity: usize,
        full: bool,
    ) -> mpsc::Receiver<SchedulerMessage> {
        let (stream, receiver) = mpsc::channel(capacity);
        if full {
            for _ in 0..capacity {
                stream.try_send(SchedulerMessage::default()).unwrap();
            }
        }
        let heart_beat = HeartBeat {
            standby: false,
            delay_us: 0,
            arrival: Instant::now(),
        };
        connection_event(manager, ConnectionEvent::Live { heart_beat, stream });
        receiver
    }

    fn queue_results(manager: &mut Manager, count: usize) {
        for _ in 0..count {
            manager.queue_result(0, AtomicTxnBatchResult::default(), None, Instant::now());
        }
    }

    fn closed_on_drop(manager: &Manager) -> u64 {
        manager.sessions[0].metrics.disconnect_reason[DisconnectReason::ResultDropped as usize]
    }

    #[tokio::test]
    async fn result_dropped_with_the_stream_full_closes_the_session() {
        let (mut manager, _receivers) = new_manager();
        let _stream = live(&mut manager, 1, true);
        queue_results(&mut manager, MAX_RESULTS_QUEUED);
        manager.send_results(0);
        assert_eq!(manager.metrics.result_message_blocked, 1);
        assert!(manager.sessions[0].connection.is_some());

        queue_results(&mut manager, 1);
        assert_eq!(manager.metrics.result_dropped_full, 1);
        assert!(manager.sessions[0].connection.is_none());
        assert_eq!(closed_on_drop(&manager), 1);
        // The queue goes with the connection; the session reconnects after its backoff.
        assert!(manager.sessions[0].results.is_empty());
        assert_eq!(
            manager.metrics.result_dropped_stale,
            MAX_RESULTS_QUEUED as u64
        );
        assert!(manager.sessions[0].backoff_until > Instant::now());
    }

    #[tokio::test]
    async fn result_dropped_while_reconnecting_keeps_the_connection() {
        let (mut manager, _receivers) = new_manager();
        let _stream = live(&mut manager, 1, true);
        queue_results(&mut manager, 1);
        manager.send_results(0);
        connection_event(&mut manager, ConnectionEvent::Closed(DisconnectReason::Io));
        manager.connect(Instant::now() + Duration::from_secs(2));
        assert!(manager.sessions[0].connection.is_some());

        // The stream it found full is gone: no stream, nothing to close for.
        queue_results(&mut manager, MAX_RESULTS_QUEUED + 1);
        assert_eq!(manager.metrics.result_dropped_full, 1);
        assert!(manager.sessions[0].connection.is_some());
        assert_eq!(closed_on_drop(&manager), 0);
        assert_eq!(manager.sessions[0].results.len(), MAX_RESULTS_QUEUED);

        // Live again on a stream not tried yet: what it found full before does not count.
        let _stream = live(&mut manager, 1, false);
        queue_results(&mut manager, 1);
        assert_eq!(manager.metrics.result_dropped_full, 2);
        assert_eq!(closed_on_drop(&manager), 0);
    }

    #[tokio::test]
    async fn result_dropped_after_the_stream_took_results_keeps_the_connection() {
        let (mut manager, _receivers) = new_manager();
        let mut stream = live(&mut manager, 1, true);
        queue_results(&mut manager, 1);
        manager.send_results(0);
        assert_eq!(manager.metrics.result_message_blocked, 1);
        stream.try_recv().unwrap();
        manager.send_results(0);
        assert_eq!(manager.metrics.result_message, 1);

        // Its last try took them: whatever fills the queue now, the stream was not what held it.
        queue_results(&mut manager, MAX_RESULTS_QUEUED + 1);
        assert_eq!(manager.metrics.result_dropped_full, 1);
        assert_eq!(closed_on_drop(&manager), 0);
    }

    #[tokio::test]
    async fn result_dropped_with_the_stream_closed_keeps_the_connection() {
        // Closed when the results were tried.
        let (mut manager, _receivers) = new_manager();
        drop(live(&mut manager, 1, false));
        queue_results(&mut manager, MAX_RESULTS_QUEUED);
        manager.send_results(0);
        assert_eq!(manager.metrics.result_message_blocked, 1);
        queue_results(&mut manager, 1);
        assert_eq!(manager.metrics.result_dropped_full, 1);
        assert!(manager.sessions[0].connection.is_some());
        assert_eq!(closed_on_drop(&manager), 0);

        // Full when tried, closed since: the connection's own close is on its way.
        let (mut manager, _receivers) = new_manager();
        let stream = live(&mut manager, 1, true);
        queue_results(&mut manager, MAX_RESULTS_QUEUED);
        manager.send_results(0);
        drop(stream);
        queue_results(&mut manager, 1);
        assert_eq!(manager.metrics.result_dropped_full, 1);
        assert!(manager.sessions[0].connection.is_some());
        assert_eq!(closed_on_drop(&manager), 0);
    }

    #[tokio::test]
    async fn results_dropped_stale_or_unknown_keep_the_connection() {
        let (mut manager, _receivers) = new_manager();
        let _stream = live(&mut manager, 1, true);
        queue_results(&mut manager, MAX_RESULTS_QUEUED);
        manager.send_results(0);
        let owner = |generation| BatchOwner {
            session: 0,
            generation,
            seq_id: 1,
            arrival: Instant::now(),
        };
        let generation = manager.sessions[0].generation;

        manager.on_outbound(result(7));
        manager.batches.insert(8, owner(generation + 1));
        manager.on_outbound(result(8));
        assert_eq!(manager.metrics.result_dropped_unknown, 1);
        assert_eq!(manager.metrics.result_dropped_stale, 1);
        assert!(manager.sessions[0].connection.is_some());
        assert_eq!(closed_on_drop(&manager), 0);

        // One of this session's own, with nowhere to go, does close it.
        manager.batches.insert(9, owner(generation));
        manager.on_outbound(result(9));
        assert_eq!(manager.metrics.result_dropped_full, 1);
        assert_eq!(closed_on_drop(&manager), 1);
    }

    fn result(seq_id: u32) -> BamOutboundMessage {
        BamOutboundMessage::AtomicTxnBatchResult(bam_types::AtomicTxnBatchResult {
            seq_id,
            result: None,
        })
    }

    /// Batch `id` of session 0's connection now, handed to the BAM path.
    fn track_batch(manager: &mut Manager, id: u32) {
        let owner = BatchOwner {
            session: 0,
            generation: manager.sessions[0].generation,
            seq_id: id,
            arrival: Instant::now(),
        };
        manager.batches.insert(id, owner);
    }

    #[tokio::test]
    async fn result_of_a_closed_connection_dropped_stale() {
        let (mut manager, _receivers) = new_manager();
        let _stream = live(&mut manager, 1, false);
        track_batch(&mut manager, 9);
        connection_event(&mut manager, ConnectionEvent::Closed(DisconnectReason::Io));
        manager.connect(Instant::now() + Duration::from_secs(2));
        let _stream = live(&mut manager, 1, false);

        // The batch ran across the reconnect: its result is the old connection's.
        manager.on_outbound(result(9));
        assert_eq!(manager.metrics.result_dropped_stale, 1);
        assert!(manager.sessions[0].results.is_empty());
        assert!(manager.batches.is_empty());

        // One of the new connection's goes out.
        track_batch(&mut manager, 10);
        manager.on_outbound(result(10));
        assert_eq!(manager.sessions[0].results.len(), 1);
        manager.send_results(0);
        assert_eq!(manager.metrics.result_message, 1);
        assert_eq!(manager.metrics.result_dropped_stale, 1);
    }

    #[tokio::test]
    async fn results_of_a_session_reset_dropped_once() {
        for reset in ["set-identity", "disable", "builder moved"] {
            let (mut manager, _receivers) = new_manager();
            let _stream = live(&mut manager, 1, false);
            queue_results(&mut manager, 3);
            track_batch(&mut manager, 9);
            match reset {
                "set-identity" => manager.switch_identity(Arc::new(Keypair::new()), Instant::now()),
                "disable" => {
                    manager.control.update(Some(false), None).unwrap();
                    manager.follow_config(Instant::now());
                }
                _ => {
                    let builder = YucaBuilder::parse("127.0.0.1:2").unwrap();
                    manager.control.update(None, Some((0, builder))).unwrap();
                    manager.follow_config(Instant::now());
                }
            }
            assert!(manager.sessions[0].connection.is_none(), "{reset}");
            assert_eq!(manager.metrics.result_dropped_stale, 3, "{reset}");
            manager.on_outbound(result(9));
            assert_eq!(manager.metrics.result_dropped_stale, 4, "{reset}");
        }
    }

    #[tokio::test]
    async fn results_queued_cleared_as_the_connection_closes() {
        let (mut manager, _receivers) = new_manager();
        let _stream = live(&mut manager, 1, false);
        queue_results(&mut manager, 3);
        connection_event(&mut manager, ConnectionEvent::Closed(DisconnectReason::Io));
        assert!(manager.sessions[0].results.is_empty());
        assert_eq!(manager.metrics.result_dropped_stale, 3);

        manager.connect(Instant::now() + Duration::from_secs(2));
        let _stream = live(&mut manager, 1, false);
        queue_results(&mut manager, 2);
        connection_event(
            &mut manager,
            ConnectionEvent::Closed(DisconnectReason::Silence),
        );
        assert!(manager.sessions[0].results.is_empty());
        assert_eq!(manager.metrics.result_dropped_stale, 5);
        assert_eq!(closed_on_drop(&manager), 0);
    }

    #[test]
    fn rtt_smoothed_as_rfc_9002() {
        let rtt = Rtt::update(None, 80 * MS);
        assert_eq!(
            rtt,
            Rtt {
                sample: 80 * MS,
                smoothed: 80 * MS,
                deviation: 40 * MS,
            }
        );
        let rtt = Rtt::update(Some(rtt), 160 * MS);
        assert_eq!(
            rtt,
            Rtt {
                sample: 160 * MS,
                smoothed: 90 * MS,
                deviation: 50 * MS,
            }
        );
    }

    #[test]
    fn percentiles_of_a_histogram() {
        let mut histogram = histogram();
        let empty = Percentiles::of(&histogram);
        assert_eq!((empty.p50, empty.max), (None, None));
        for value in 1..=100 {
            record(&mut histogram, value * 1000);
        }
        let percentiles = Percentiles::of(&histogram);
        // 1/100 of a power of two per bucket, the rank rounded up.
        for (got, want) in [
            (percentiles.p50, 50_000i64),
            (percentiles.p90, 90_000),
            (percentiles.p99, 99_000),
            (percentiles.max, 100_000),
        ] {
            let got = got.unwrap();
            assert!(got.abs_diff(want) <= want as u64 / 20, "{got} {want}");
        }
        // Over the max: the max.
        record(&mut histogram, u64::MAX);
        let max = Percentiles::of(&histogram).max.unwrap() as u64;
        assert!(max.abs_diff(HISTOGRAM_MAX) <= HISTOGRAM_MAX / 50, "{max}");
    }

    #[test]
    fn retired_batches_before_the_floor_wrapping() {
        let retired = RetiredBatches::default();
        // Never set: none, as under BAM.
        assert!(![0, 1, u32::MAX].into_iter().any(|id| retired.drops(id)));
        for floor in [5, 0, 3] {
            retired.retire_before(floor);
            for (id, dropped) in [
                (floor.wrapping_sub(1), true),
                (floor.wrapping_sub(1 << 31), true),
                (floor, false),
                (floor.wrapping_add(1), false),
                (floor.wrapping_add((1 << 31) - 1), false),
            ] {
                assert_eq!(retired.drops(id), dropped, "floor {floor} id {id}");
            }
        }
        assert_eq!(retired.take_dropped(), 6);
        assert_eq!(retired.take_dropped(), 0);
        retired.clear();
        assert!(!retired.drops(2));
    }

    #[test]
    fn results_counted_by_reason() {
        let scheduling_error = |error: i32| AtomicTxnBatchResult {
            result: Some(atomic_txn_batch_result::Result::NotCommitted(
                NotCommitted {
                    reason: Some(not_committed::Reason::SchedulingError(error)),
                },
            )),
            ..AtomicTxnBatchResult::default()
        };
        let mut metrics = Metrics::default();
        for (error, refusal) in [
            (SchedulingError::PohTimeout, None),
            (SchedulingError::OutsideLeaderSlot, None),
            (SchedulingError::ContainerFull, None),
            (SchedulingError::ContainerFull, None),
            (SchedulingError::OutsideLeaderSlot, Some(Refusal::NotActive)),
            (SchedulingError::ContainerFull, Some(Refusal::NotOwned)),
            (SchedulingError::ContainerFull, Some(Refusal::NoRoom)),
        ] {
            metrics.count_result(&scheduling_error(error as i32), refusal);
        }
        // A reason this client does not know.
        metrics.count_result(&scheduling_error(77), None);
        metrics.count_result(
            &AtomicTxnBatchResult {
                result: Some(atomic_txn_batch_result::Result::Committed(
                    jito_protos::proto::yuca_types::Committed::default(),
                )),
                ..AtomicTxnBatchResult::default()
            },
            None,
        );
        assert_eq!(
            [
                metrics.result_scheduling_error,
                metrics.result_poh_timeout,
                metrics.result_outside_leader_slot_bam,
                metrics.result_container_full_bam,
                metrics.result_outside_leader_slot_not_active,
                metrics.result_container_full_not_owned,
                metrics.result_container_full_no_room,
                metrics.result_committed,
            ],
            [8, 1, 1, 2, 1, 1, 1, 1]
        );
    }

    #[test]
    fn wallclock_of_an_instant() {
        let now = Instant::now();
        let wall = wallclock_ns(now, now);
        assert!((wallclock_ns(now + 5 * MS, now) - wall - 5_000_000).abs() < 1_000_000);
        assert!((wall - wallclock_ns(now - 5 * MS, now) - 5_000_000).abs() < 1_000_000);
    }
}
