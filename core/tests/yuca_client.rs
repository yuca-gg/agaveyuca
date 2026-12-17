//! The Yuca client against fake builders over loopback TCP.
#![allow(clippy::arithmetic_side_effects)]

use {
    arc_swap::ArcSwap,
    jito_protos::proto::{
        bam_types,
        yuca_api::{
            AuthChallengeRequest, AuthChallengeResponse, ConfigRequest, ConfigResponse,
            ForwardBundlesAck, ForwardBundlesMessage, SchedulerMessage, SchedulerResponse,
            SchedulerResponseV0, forward_bundles_message,
            scheduler_message::VersionedMsg,
            scheduler_message_v0::Msg,
            scheduler_response,
            scheduler_response_v0::Resp,
            yuca_api_server::{YucaApi, YucaApiServer},
        },
        yuca_types::{
            self, AtomicTxnBatch, AuthProof, BuilderHeartBeat, ClientSlotReport, ForwardedBundle,
            ForwardedTransaction, LeaderState, MultipleAtomicTxnBatch, Ping, Socket, TxnSource,
            YucaConfig, atomic_txn_batch_result, not_committed,
        },
    },
    solana_core::{
        bam_dependencies::{BamConnectionState, BamOutboundMessage},
        packet_bundle::PacketBundle,
        proxy::block_engine_stage::BlockBuilderFeeInfo,
        yuca_config::{YucaBuilder, YucaConfig as ClientConfig, YucaControl, YucaSessionState},
        yuca_convert::auth_payload,
        yuca_hooks::{BLOCK_ENGINE_PACKET, TeedBundle, YucaTxnTap},
        yuca_leader_state::{LeaderWindow, YucaLeaderState},
        yuca_manager::{BatchWait, BatchWaits, RetiredBatches, YucaDependencies, YucaManager},
    },
    solana_gossip::{cluster_info::ClusterInfo, contact_info::ContactInfo},
    solana_hash::Hash,
    solana_keypair::Keypair,
    solana_message::v1::{MAX_TRANSACTION_SIZE, V1_PREFIX},
    solana_net_utils::SocketAddrSpace,
    solana_packet::PACKET_DATA_SIZE,
    solana_perf::packet::{BytesPacket, PacketBatch, PacketFlags},
    solana_pubkey::Pubkey,
    solana_signature::Signature,
    solana_signer::Signer,
    solana_time_utils::timestamp,
    solana_turbine::ShredReceiverAddresses,
    std::{
        net::SocketAddr,
        str::FromStr,
        sync::{
            Arc, Mutex,
            atomic::{AtomicBool, AtomicU8, AtomicU64, Ordering},
        },
        thread,
        time::{Duration, Instant},
    },
    tokio::sync::mpsc,
    tokio_stream::wrappers::ReceiverStream,
    tonic::{Request, Response, Status, Streaming},
};

const CHALLENGE: &str = "challenge-0b6b8d3e-6a4c-4f0e-9c1d-2f5a7b9e1c3d";
const BUILDER_HEARTBEAT: Duration = Duration::from_millis(100);

fn response(resp: Resp) -> SchedulerResponse {
    SchedulerResponse {
        versioned_msg: Some(scheduler_response::VersionedMsg::V0(SchedulerResponseV0 {
            resp: Some(resp),
        })),
    }
}

fn socket(port: u32) -> Option<Socket> {
    Some(Socket {
        ip: "127.0.0.1".to_owned(),
        port,
    })
}

/// A builder: what it does is set by the test, what it got is kept for the test.
struct Builder {
    challenge: Mutex<String>,
    challenge_delay: Mutex<Duration>,
    /// Ends the scheduler stream after the proof, before any heartbeat.
    refuse_proof: AtomicBool,
    heartbeats: AtomicBool,
    standby: AtomicBool,
    /// What its heartbeats say it takes: nothing, as a builder before the capabilities.
    capabilities: AtomicU64,
    config: Mutex<Option<YucaConfig>>,
    config_delay: Mutex<Duration>,

    challenges: AtomicU64,
    configs: AtomicU64,
    /// Verified proofs, in order.
    proofs: Mutex<Vec<AuthProof>>,
    /// Every message after the proof on every scheduler stream, with when it came.
    received: Mutex<Vec<(Instant, Msg)>>,
    /// Every message of every bundle stream, with the stream's number, by opening.
    bundle_messages: Mutex<Vec<(u64, forward_bundles_message::Msg)>>,
    bundle_streams_opened: AtomicU64,
    /// The bundle stream to end.
    end_bundle_stream: Mutex<Option<u64>>,
    /// Reads no bundle stream: their HTTP/2 windows stay closed.
    hold_bundles: AtomicBool,
    /// The live scheduler stream; dropping it ends the stream.
    stream: Mutex<Option<mpsc::Sender<Result<SchedulerResponse, Status>>>>,
}

impl Builder {
    fn new(tpu_port: u32) -> Arc<Self> {
        Arc::new(Self {
            challenge: Mutex::new(CHALLENGE.to_owned()),
            challenge_delay: Mutex::new(Duration::ZERO),
            refuse_proof: AtomicBool::new(false),
            heartbeats: AtomicBool::new(true),
            standby: AtomicBool::new(false),
            capabilities: AtomicU64::new(0),
            config: Mutex::new(Some(YucaConfig {
                tpu_sock: socket(tpu_port),
                tpu_fwd_sock: socket(tpu_port + 1),
                shred_socks: vec![socket(tpu_port + 2).unwrap()],
            })),
            config_delay: Mutex::new(Duration::ZERO),
            challenges: AtomicU64::new(0),
            configs: AtomicU64::new(0),
            proofs: Mutex::new(Vec::new()),
            received: Mutex::new(Vec::new()),
            bundle_messages: Mutex::new(Vec::new()),
            bundle_streams_opened: AtomicU64::new(0),
            end_bundle_stream: Mutex::new(None),
            hold_bundles: AtomicBool::new(false),
            stream: Mutex::new(None),
        })
    }

    fn proofs(&self) -> usize {
        self.proofs.lock().unwrap().len()
    }

    /// The identity each proof proved, in order.
    fn proof_pubkeys(&self) -> Vec<Pubkey> {
        self.proofs
            .lock()
            .unwrap()
            .iter()
            .map(|proof| Pubkey::from_str(&proof.validator_pubkey).unwrap())
            .collect()
    }

    /// Sends `resp` on the live scheduler stream.
    fn send(&self, resp: Resp) {
        let stream = self.stream.lock().unwrap().clone().expect("a live stream");
        stream.try_send(Ok(response(resp))).unwrap();
    }

    fn end_stream(&self) {
        self.stream.lock().unwrap().take();
    }

    fn received<T>(&self, pick: impl Fn(&Msg) -> Option<T>) -> Vec<T> {
        self.received
            .lock()
            .unwrap()
            .iter()
            .filter_map(|(_, msg)| pick(msg))
            .collect()
    }

    fn leader_states(&self) -> Vec<LeaderState> {
        self.received(|msg| match msg {
            Msg::LeaderState(state) => Some(state.clone()),
            _ => None,
        })
    }

    fn slot_reports(&self) -> Vec<(Instant, ClientSlotReport)> {
        self.received
            .lock()
            .unwrap()
            .iter()
            .filter_map(|(at, msg)| match msg {
                Msg::ClientSlotReport(report) => Some((*at, report.clone())),
                _ => None,
            })
            .collect()
    }

    /// The transactions forwarded on the bundle streams, in order.
    fn forwarded_txns(&self) -> Vec<ForwardedTransaction> {
        self.bundle_messages()
            .into_iter()
            .filter_map(|msg| match msg {
                forward_bundles_message::Msg::ForwardedTransactions(txns) => Some(txns.txns),
                _ => None,
            })
            .flatten()
            .collect()
    }

    fn results(&self) -> Vec<yuca_types::AtomicTxnBatchResult> {
        self.received(|msg| match msg {
            Msg::MultipleAtomicTxnBatchResult(results) => Some(results.results.clone()),
            _ => None,
        })
        .concat()
    }

    /// Every message of every bundle stream.
    fn bundle_messages(&self) -> Vec<forward_bundles_message::Msg> {
        self.bundle_stream_messages()
            .into_iter()
            .map(|(_, msg)| msg)
            .collect()
    }

    /// Every message of every bundle stream, with the stream's number.
    fn bundle_stream_messages(&self) -> Vec<(u64, forward_bundles_message::Msg)> {
        self.bundle_messages.lock().unwrap().clone()
    }

    fn verify(proof: &AuthProof) -> bool {
        let payload = auth_payload(&proof.challenge_to_sign).unwrap();
        let pubkey = Pubkey::from_str(&proof.validator_pubkey).unwrap();
        Signature::from_str(&proof.signature)
            .unwrap()
            .verify(pubkey.as_ref(), &payload)
    }
}

struct FakeBuilder(Arc<Builder>);

#[tonic::async_trait]
impl YucaApi for FakeBuilder {
    async fn get_auth_challenge(
        &self,
        _: Request<AuthChallengeRequest>,
    ) -> Result<Response<AuthChallengeResponse>, Status> {
        self.0.challenges.fetch_add(1, Ordering::Relaxed);
        let delay = *self.0.challenge_delay.lock().unwrap();
        tokio::time::sleep(delay).await;
        Ok(Response::new(AuthChallengeResponse {
            challenge_to_sign: self.0.challenge.lock().unwrap().clone(),
        }))
    }

    async fn get_builder_config(
        &self,
        _: Request<ConfigRequest>,
    ) -> Result<Response<ConfigResponse>, Status> {
        self.0.configs.fetch_add(1, Ordering::Relaxed);
        let delay = *self.0.config_delay.lock().unwrap();
        tokio::time::sleep(delay).await;
        Ok(Response::new(ConfigResponse {
            yuca_config: self.0.config.lock().unwrap().clone(),
        }))
    }

    type InitSchedulerStreamStream = ReceiverStream<Result<SchedulerResponse, Status>>;

    async fn init_scheduler_stream(
        &self,
        request: Request<Streaming<SchedulerMessage>>,
    ) -> Result<Response<Self::InitSchedulerStreamStream>, Status> {
        let mut inbound = request.into_inner();
        let (tx, rx) = mpsc::channel(1024);
        let builder = self.0.clone();
        tokio::spawn(async move {
            let Ok(Some(SchedulerMessage {
                versioned_msg: Some(VersionedMsg::V0(first)),
            })) = inbound.message().await
            else {
                return;
            };
            let Some(Msg::AuthProof(proof)) = first.msg else {
                return;
            };
            if builder.refuse_proof.load(Ordering::Relaxed) || !Builder::verify(&proof) {
                let _ = tx.send(Err(Status::permission_denied("refused"))).await;
                return;
            }
            builder.proofs.lock().unwrap().push(proof);
            *builder.stream.lock().unwrap() = Some(tx.clone());
            drop(tx);
            let mut heartbeat = tokio::time::interval(BUILDER_HEARTBEAT);
            loop {
                tokio::select! {
                    message = inbound.message() => {
                        let Ok(Some(SchedulerMessage { versioned_msg: Some(VersionedMsg::V0(message)) })) = message else {
                            break;
                        };
                        if let Some(msg) = message.msg {
                            builder.received.lock().unwrap().push((Instant::now(), msg));
                        }
                    }
                    _ = heartbeat.tick() => {
                        if !builder.heartbeats.load(Ordering::Relaxed) {
                            continue;
                        }
                        let Some(stream) = builder.stream.lock().unwrap().clone() else {
                            break;
                        };
                        let _ = stream.try_send(Ok(response(Resp::HeartBeat(BuilderHeartBeat {
                            time_sent_microseconds: 1,
                            standby: builder.standby.load(Ordering::Relaxed),
                            capabilities: builder.capabilities.load(Ordering::Relaxed),
                        }))));
                    }
                }
            }
        });
        Ok(Response::new(ReceiverStream::new(rx)))
    }

    async fn forward_bundles(
        &self,
        request: Request<Streaming<ForwardBundlesMessage>>,
    ) -> Result<Response<ForwardBundlesAck>, Status> {
        let mut inbound = request.into_inner();
        let stream = self.0.bundle_streams_opened.fetch_add(1, Ordering::Relaxed);
        let mut received = 0;
        loop {
            let end = {
                let mut end = self.0.end_bundle_stream.lock().unwrap();
                end.take_if(|end| *end == stream).is_some()
            };
            if end {
                break;
            }
            if self.0.hold_bundles.load(Ordering::Relaxed) {
                tokio::time::sleep(Duration::from_millis(5)).await;
                continue;
            }
            // Never waits on the stream more than 5 ms: a hold set meanwhile reads nothing more.
            tokio::select! {
                message = inbound.message() => {
                    let Ok(Some(ForwardBundlesMessage { msg: Some(msg) })) = message else {
                        break;
                    };
                    received += 1;
                    self.0.bundle_messages.lock().unwrap().push((stream, msg));
                }
                () = tokio::time::sleep(Duration::from_millis(5)) => {}
            }
        }
        Ok(Response::new(ForwardBundlesAck {
            bundles_received: received,
        }))
    }
}

async fn start_builder(builder: Arc<Builder>) -> SocketAddr {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    // The HTTP/2 defaults, as the Yuca builder keeps them: 64 KiB windows.
    tokio::spawn(
        tonic::transport::Server::builder()
            .initial_stream_window_size(65_535)
            .initial_connection_window_size(65_535)
            .add_service(YucaApiServer::new(FakeBuilder(builder)))
            .serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(listener)),
    );
    addr
}

/// The client with what the validator around it would hold.
struct Client {
    exit: Arc<AtomicBool>,
    manager: Option<YucaManager>,
    control: Arc<YucaControl>,
    cluster_info: Arc<ClusterInfo>,
    bam_enabled: Arc<AtomicU8>,
    bam_tpu_info: Arc<ArcSwap<Option<(SocketAddr, SocketAddr)>>>,
    shreds: Arc<ArcSwap<ShredReceiverAddresses>>,
    batches: crossbeam_channel::Receiver<bam_types::MultipleAtomicTxnBatch>,
    /// What the BAM scheduler drops before it runs a batch.
    retired: Arc<RetiredBatches>,
    outbound: mpsc::Sender<BamOutboundMessage>,
    bundles: mpsc::Sender<TeedBundle>,
    /// What sigverify hands the banking stage goes through it.
    txn_tap: Arc<YucaTxnTap>,
    /// What the BAM scheduler says of its dispatches.
    waits: Arc<BatchWaits>,
    fee_info: Arc<ArcSwap<BlockBuilderFeeInfo>>,
    leader_state: Arc<Mutex<Option<YucaLeaderState>>>,
    /// The slot of the leader bank open.
    leader_bank: Arc<Mutex<Option<u64>>>,
    /// Where this validator stands against its next leader window.
    leader_window: Arc<Mutex<LeaderWindow>>,
    /// Makes the manager panic, as it next polls the leader state.
    panic: Arc<AtomicBool>,
    /// The states the bundle stage saw, each change once.
    bam_states: Arc<Mutex<Vec<BamConnectionState>>>,
    bundle_stage: Option<thread::JoinHandle<()>>,
}

/// A block builder as a Block Engine reports it.
fn block_builder() -> BlockBuilderFeeInfo {
    BlockBuilderFeeInfo {
        block_builder: Pubkey::new_unique(),
        block_builder_commission: 5,
    }
}

impl Client {
    /// With the block builder a Block Engine reported.
    fn start(builders: &[SocketAddr], identity: Keypair) -> Self {
        Self::start_with(builders, identity, block_builder(), 1)
    }

    fn start_with_fee_info(
        builders: &[SocketAddr],
        identity: Keypair,
        fee_info: BlockBuilderFeeInfo,
    ) -> Self {
        Self::start_with(builders, identity, fee_info, 1)
    }

    fn start_with_bundle_streams(
        builders: &[SocketAddr],
        identity: Keypair,
        bundle_streams: usize,
    ) -> Self {
        Self::start_with(builders, identity, block_builder(), bundle_streams)
    }

    fn start_with(
        builders: &[SocketAddr],
        identity: Keypair,
        fee_info: BlockBuilderFeeInfo,
        bundle_streams: usize,
    ) -> Self {
        // By name: the client connects to the address resolved once, the name its authority.
        let list = builders
            .iter()
            .map(|addr| format!("localhost:{}", addr.port()))
            .collect::<Vec<_>>()
            .join(",");
        let control = Arc::new(YucaControl::new(
            ClientConfig::parse(&list)
                .unwrap()
                .with_bundle_streams(bundle_streams)
                .unwrap(),
        ));
        let exit = Arc::new(AtomicBool::new(false));
        let bam_enabled = Arc::new(AtomicU8::new(BamConnectionState::Disconnected as u8));
        let bam_tpu_info = Arc::new(ArcSwap::from_pointee(None));
        let shreds = Arc::new(ArcSwap::from_pointee(ShredReceiverAddresses::new()));
        let (batch_sender, batches) = crossbeam_channel::unbounded();
        let retired = Arc::new(RetiredBatches::default());
        let (outbound, outbound_receiver) = mpsc::channel(1024);
        let (bundles, bundle_receiver) = mpsc::channel(1024);
        let (txn_tap, txn_receiver) = YucaTxnTap::new();
        let waits = Arc::new(BatchWaits::default());
        let fee_info = Arc::new(ArcSwap::from_pointee(fee_info));
        let leader_state = Arc::new(Mutex::new(None));
        let leader_bank = Arc::new(Mutex::new(None));
        let leader_window = Arc::new(Mutex::new(LeaderWindow::Leading));
        let cluster_info = Arc::new(ClusterInfo::new(
            ContactInfo::new_localhost(&identity.pubkey(), timestamp()),
            Arc::new(identity),
            SocketAddrSpace::Unspecified,
        ));

        // The bundle stage drains the Block Engine bundles when asked.
        let bam_states = Arc::new(Mutex::new(Vec::new()));
        let bundle_stage = {
            let exit = exit.clone();
            let bam_enabled = bam_enabled.clone();
            let bam_states = bam_states.clone();
            thread::spawn(move || {
                while !exit.load(Ordering::Relaxed) {
                    let state = BamConnectionState::from_u8(bam_enabled.load(Ordering::Acquire));
                    let mut states = bam_states.lock().unwrap();
                    if states.last() != Some(&state) {
                        states.push(state);
                    }
                    drop(states);
                    let _ = bam_enabled.compare_exchange(
                        BamConnectionState::DrainingBlockEngine as u8,
                        BamConnectionState::BlockEngineDrained as u8,
                        Ordering::AcqRel,
                        Ordering::Relaxed,
                    );
                    thread::sleep(Duration::from_millis(1));
                }
            })
        };

        let source = leader_state.clone();
        let bank = leader_bank.clone();
        let window = leader_window.clone();
        let panic = Arc::new(AtomicBool::new(false));
        let panics = panic.clone();
        let manager = YucaManager::start(YucaDependencies {
            exit: exit.clone(),
            control: control.clone(),
            cluster_info: cluster_info.clone(),
            bam_enabled: bam_enabled.clone(),
            bam_tpu_info: bam_tpu_info.clone(),
            bam_shred_receiver_addresses: shreds.clone(),
            batch_sender,
            retired: retired.clone(),
            results_dropped: Arc::default(),
            waits: waits.clone(),
            outbound_receiver,
            bundle_receiver,
            txn_tap: txn_tap.clone(),
            txn_receiver,
            block_builder_fee_info: fee_info.clone(),
            leader_state: Box::new(move |_| {
                assert!(!panics.load(Ordering::Relaxed), "the manager panics");
                source.lock().unwrap().take()
            }),
            leader_bank_slot: Box::new(move || *bank.lock().unwrap()),
            leader_window: Box::new(move || *window.lock().unwrap()),
        });
        Self {
            exit,
            manager: Some(manager),
            control,
            cluster_info,
            bam_enabled,
            bam_tpu_info,
            shreds,
            batches,
            retired,
            outbound,
            bundles,
            txn_tap,
            waits,
            fee_info,
            leader_state,
            leader_bank,
            leader_window,
            panic,
            bam_states,
            bundle_stage: Some(bundle_stage),
        }
    }

    fn state(&self, index: usize) -> YucaSessionState {
        self.control.status().sessions[index].state
    }

    fn active(&self) -> Option<usize> {
        self.control.status().active
    }

    /// The changes the bundle stage saw, but `BlockEngineDrained`, which the client may replace
    /// before the bundle stage looks again.
    fn bam_transitions(&self) -> Vec<BamConnectionState> {
        let mut states: Vec<_> = self
            .bam_states
            .lock()
            .unwrap()
            .iter()
            .copied()
            .filter(|state| *state != BamConnectionState::BlockEngineDrained)
            .collect();
        states.dedup();
        states
    }

    /// A leader bank of `slot` opens and closes: a batch for it, or for a slot before it, is
    /// for no later slot, and goes to the BAM path as it comes.
    async fn led(&self, slot: u64) {
        *self.leader_bank.lock().unwrap() = Some(slot);
        tokio::time::sleep(Duration::from_millis(20)).await;
        *self.leader_bank.lock().unwrap() = None;
    }

    fn bam_state(&self) -> BamConnectionState {
        BamConnectionState::from_u8(self.bam_enabled.load(Ordering::Acquire))
    }

    /// What set-identity does last, once everything else took the key.
    fn set_identity(&self, identity: &Keypair) {
        self.cluster_info
            .set_keypair(Arc::new(identity.insecure_clone()));
    }
}

impl Drop for Client {
    fn drop(&mut self) {
        self.exit.store(true, Ordering::Relaxed);
        if let Some(manager) = self.manager.take() {
            manager.join().unwrap();
        }
        self.bundle_stage.take().unwrap().join().unwrap();
    }
}

async fn wait_for(what: &str, timeout: Duration, condition: impl Fn() -> bool) {
    let start = Instant::now();
    while !condition() {
        assert!(start.elapsed() < timeout, "timed out waiting for {what}");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

const SOON: Duration = Duration::from_secs(3);

async fn one_builder() -> (Arc<Builder>, Client, Keypair) {
    let builder = Builder::new(7000);
    let addr = start_builder(builder.clone()).await;
    let identity = Keypair::new();
    let client = Client::start(&[addr], identity.insecure_clone());
    wait_for("the builder to build", SOON, || {
        client.bam_state() == BamConnectionState::Connected
    })
    .await;
    client.led(100).await;
    (builder, client, identity)
}

#[tokio::test(flavor = "multi_thread")]
async fn test_proof_accepted_and_builder_takes_the_block() {
    let (builder, client, identity) = one_builder().await;

    let proofs = builder.proofs.lock().unwrap().clone();
    assert_eq!(builder.challenges.load(Ordering::Relaxed), 1);
    assert_eq!(proofs.len(), 1);
    assert_eq!(proofs[0].challenge_to_sign, CHALLENGE);
    assert_eq!(proofs[0].validator_pubkey, identity.pubkey().to_string());
    assert_eq!(client.state(0), YucaSessionState::Healthy);
    assert_eq!(client.active(), Some(0));
    assert_eq!(
        **client.bam_tpu_info.load(),
        Some((
            "127.0.0.1:7000".parse().unwrap(),
            "127.0.0.1:7001".parse().unwrap()
        ))
    );
    assert_eq!(
        client.shreds.load().as_slice(),
        ["127.0.0.1:7002".parse::<SocketAddr>().unwrap()]
    );
    // A heartbeat at once, the config at once.
    wait_for("a ValidatorHeartBeat", SOON, || {
        !builder
            .received(|msg| matches!(msg, Msg::HeartBeat(_)).then_some(()))
            .is_empty()
    })
    .await;
    assert_eq!(builder.configs.load(Ordering::Relaxed), 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn test_proof_refused_and_bad_challenge_retry_with_backoff() {
    let builder = Builder::new(7000);
    builder.refuse_proof.store(true, Ordering::Relaxed);
    let addr = start_builder(builder.clone()).await;
    let client = Client::start(&[addr], Keypair::new());

    // 0.125..0.25 s, 0.25..0.5 s, then 0.5..1 s between attempts.
    tokio::time::sleep(Duration::from_millis(2500)).await;
    let attempts = builder.challenges.load(Ordering::Relaxed);
    assert!((3..=8).contains(&attempts), "{attempts} attempts");
    assert_eq!(builder.proofs(), 0);
    assert_ne!(client.state(0), YucaSessionState::Healthy);
    assert_eq!(client.bam_state(), BamConnectionState::Disconnected);

    // A challenge that is not 46 bytes is never signed.
    *builder.challenge.lock().unwrap() = "challenge-short".to_owned();
    builder.refuse_proof.store(false, Ordering::Relaxed);
    let before = builder.challenges.load(Ordering::Relaxed);
    wait_for("another challenge", SOON, || {
        builder.challenges.load(Ordering::Relaxed) > before + 1
    })
    .await;
    assert_eq!(builder.proofs(), 0);

    *builder.challenge.lock().unwrap() = CHALLENGE.to_owned();
    wait_for("the session", SOON, || {
        client.state(0) == YucaSessionState::Healthy
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn test_set_identity_skips_the_backoff() {
    let builder = Builder::new(7000);
    builder.refuse_proof.store(true, Ordering::Relaxed);
    let addr = start_builder(builder.clone()).await;
    let client = Client::start(&[addr], Keypair::new());
    // Refused three times: the next attempt is 0.5..1 s away.
    wait_for("three refusals", SOON, || {
        builder.challenges.load(Ordering::Relaxed) == 3
            && client.state(0) == YucaSessionState::Disconnected
    })
    .await;
    builder.refuse_proof.store(false, Ordering::Relaxed);
    let new_identity = Keypair::new();
    let start = Instant::now();
    client.set_identity(&new_identity);
    wait_for("the new proof", SOON, || builder.proofs() == 1).await;
    let redone = start.elapsed();
    assert!(redone < Duration::from_millis(125), "{redone:?}");
    assert_eq!(builder.proof_pubkeys(), [new_identity.pubkey()]);
}

#[tokio::test(flavor = "multi_thread")]
async fn test_ping_gets_pong() {
    let (builder, _client, _) = one_builder().await;
    builder.send(Resp::Ping(Ping { id: 77 }));
    wait_for("the pong", SOON, || {
        builder.received(|msg| match msg {
            Msg::Pong(pong) => Some(pong.id),
            _ => None,
        }) == [77]
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn test_heartbeat_every_five_seconds() {
    let (builder, _client, _) = one_builder().await;
    tokio::time::sleep(Duration::from_millis(5500)).await;
    let heartbeats = builder
        .received
        .lock()
        .unwrap()
        .iter()
        .filter_map(|(at, msg)| matches!(msg, Msg::HeartBeat(_)).then_some(*at))
        .collect::<Vec<_>>();
    assert_eq!(heartbeats.len(), 2, "{heartbeats:?}");
    let gap = heartbeats[1] - heartbeats[0];
    assert!(
        gap > Duration::from_millis(4900) && gap < Duration::from_millis(5100),
        "{gap:?}"
    );
    // The config, every 5 s too.
    assert_eq!(builder.configs.load(Ordering::Relaxed), 2);
}

#[tokio::test(flavor = "multi_thread")]
async fn test_silence_reconnects() {
    let (builder, client, _) = one_builder().await;
    builder.heartbeats.store(false, Ordering::Relaxed);
    let silent = Instant::now();
    wait_for("the session to close", Duration::from_secs(8), || {
        client.state(0) != YucaSessionState::Healthy
    })
    .await;
    let closed = silent.elapsed();
    assert!(closed > Duration::from_millis(5800), "{closed:?}");
    assert_eq!(client.bam_state(), BamConnectionState::Disconnected);

    builder.heartbeats.store(true, Ordering::Relaxed);
    wait_for("a new session", SOON, || builder.proofs() == 2).await;
    wait_for("the builder to build", SOON, || {
        client.bam_state() == BamConnectionState::Connected
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn test_no_config_is_live_not_healthy() {
    let builder = Builder::new(7000);
    *builder.config.lock().unwrap() = None;
    let addr = start_builder(builder.clone()).await;
    let client = Client::start(&[addr], Keypair::new());
    wait_for("the session", SOON, || {
        client.state(0) == YucaSessionState::Live
    })
    .await;
    wait_for("the config call", SOON, || {
        builder.configs.load(Ordering::Relaxed) == 1
    })
    .await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(client.state(0), YucaSessionState::Live);
    assert_eq!(client.active(), None);
    assert_eq!(client.bam_state(), BamConnectionState::Disconnected);
}

/// A builder whose config gives no usable TPU never builds: the other one does.
#[tokio::test(flavor = "multi_thread")]
async fn test_builder_without_a_usable_tpu_never_builds() {
    let primary = Builder::new(7000);
    // Port 0: no TPU.
    primary.config.lock().unwrap().as_mut().unwrap().tpu_sock = socket(0);
    let secondary = Builder::new(8000);
    let addrs = [
        start_builder(primary.clone()).await,
        start_builder(secondary.clone()).await,
    ];
    let client = Client::start(&addrs, Keypair::new());
    wait_for("both sessions", SOON, || {
        client.state(0) == YucaSessionState::Healthy && client.state(1) == YucaSessionState::Healthy
    })
    .await;
    wait_for("the secondary to build", SOON, || {
        client.active() == Some(1) && client.bam_state() == BamConnectionState::Connected
    })
    .await;
    assert_eq!(
        **client.bam_tpu_info.load(),
        Some((
            "127.0.0.1:8000".parse().unwrap(),
            "127.0.0.1:8001".parse().unwrap()
        ))
    );

    // The primary's batches are not the active builder's.
    primary.send(Resp::MultipleAtomicTxnBatch(MultipleAtomicTxnBatch {
        batches: vec![batch(7, 100)],
    }));
    wait_for("the answer", SOON, || primary.results().len() == 1).await;
    assert_eq!(
        primary.results()[0].result,
        Some(atomic_txn_batch_result::Result::NotCommitted(
            yuca_types::NotCommitted {
                reason: Some(not_committed::Reason::SchedulingError(
                    yuca_types::SchedulingError::OutsideLeaderSlot as i32
                )),
            }
        ))
    );
    assert!(client.batches.try_recv().is_err());

    // The secondary gone, none builds: the block is this validator's.
    secondary.standby.store(true, Ordering::Relaxed);
    wait_for("the hand-back", SOON, || {
        client.active().is_none() && client.bam_state() == BamConnectionState::Disconnected
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn test_unanswered_calls_time_out() {
    // The config call.
    let builder = Builder::new(7000);
    *builder.config_delay.lock().unwrap() = Duration::from_secs(60);
    let addr = start_builder(builder.clone()).await;
    let client = Client::start(&[addr], Keypair::new());
    wait_for("the session", SOON, || {
        client.state(0) == YucaSessionState::Live
    })
    .await;
    let live = Instant::now();
    wait_for("the reconnect", Duration::from_secs(8), || {
        builder.challenges.load(Ordering::Relaxed) == 2
    })
    .await;
    let closed = live.elapsed();
    assert!(
        closed > Duration::from_millis(4900) && closed < Duration::from_millis(6000),
        "{closed:?}"
    );
    drop(client);

    // The challenge.
    let builder = Builder::new(7000);
    *builder.challenge_delay.lock().unwrap() = Duration::from_secs(60);
    let addr = start_builder(builder.clone()).await;
    let _client = Client::start(&[addr], Keypair::new());
    let start = Instant::now();
    wait_for("the reconnect", Duration::from_secs(8), || {
        builder.challenges.load(Ordering::Relaxed) == 2
    })
    .await;
    let closed = start.elapsed();
    assert!(closed > Duration::from_millis(4900), "{closed:?}");
}

/// A panic of the client hands the block back: the stock path builds, not empty blocks until a
/// restart.
#[tokio::test(flavor = "multi_thread")]
async fn test_manager_panic_hands_the_block_back() {
    let (_builder, mut client, _) = one_builder().await;
    assert!(!client.shreds.load().is_empty());
    client.panic.store(true, Ordering::Relaxed);
    let manager = client.manager.take().unwrap();
    let joined = tokio::task::spawn_blocking(move || manager.join())
        .await
        .unwrap();
    assert!(joined.is_err());
    assert_eq!(client.bam_state(), BamConnectionState::Disconnected);
    assert!(client.shreds.load().is_empty());
}

async fn two_builders() -> (Arc<Builder>, Arc<Builder>, Client, Keypair) {
    let primary = Builder::new(7000);
    let secondary = Builder::new(8000);
    secondary.standby.store(true, Ordering::Relaxed);
    let addrs = [
        start_builder(primary.clone()).await,
        start_builder(secondary.clone()).await,
    ];
    let identity = Keypair::new();
    let client = Client::start(&addrs, identity.insecure_clone());
    wait_for("both sessions", SOON, || {
        client.state(0) == YucaSessionState::Healthy && client.state(1) == YucaSessionState::Healthy
    })
    .await;
    wait_for("the builder to build", SOON, || {
        client.bam_state() == BamConnectionState::Connected
    })
    .await;
    client.led(100).await;
    (primary, secondary, client, identity)
}

#[tokio::test(flavor = "multi_thread")]
async fn test_two_builders_standby_switch_both_active_and_death() {
    let (primary, secondary, client, _) = two_builders().await;
    assert_eq!(client.active(), Some(0));
    assert!(client.control.status().sessions[1].standby);

    // The takeover went through the Block Engine drain.
    use BamConnectionState::*;
    wait_for("the bundle stage to see the takeover", SOON, || {
        client.bam_transitions().last() == Some(&Connected)
    })
    .await;
    assert_eq!(
        client.bam_transitions(),
        [Disconnected, DrainingBlockEngine, Connected]
    );

    // Both build: the primary does.
    secondary.standby.store(false, Ordering::Relaxed);
    wait_for("the secondary active", SOON, || {
        !client.control.status().sessions[1].standby
    })
    .await;
    assert_eq!(client.active(), Some(0));

    // The primary goes standby, the secondary builds: its TPU and shreds. The block stays with
    // the builders: no hand-back on the way.
    primary.standby.store(true, Ordering::Relaxed);
    wait_for("the switch", SOON, || client.active() == Some(1)).await;
    wait_for("the secondary's TPU", SOON, || {
        **client.bam_tpu_info.load()
            == Some((
                "127.0.0.1:8000".parse().unwrap(),
                "127.0.0.1:8001".parse().unwrap(),
            ))
    })
    .await;
    assert_eq!(
        client.shreds.load().as_slice(),
        ["127.0.0.1:8002".parse::<SocketAddr>().unwrap()]
    );
    assert_eq!(client.bam_state(), BamConnectionState::Connected);

    // The primary builds again.
    primary.standby.store(false, Ordering::Relaxed);
    wait_for("the primary", SOON, || client.active() == Some(0)).await;
    tokio::time::sleep(Duration::from_millis(20)).await;
    assert_eq!(
        client.bam_transitions(),
        [Disconnected, DrainingBlockEngine, Connected]
    );

    // Both standby: none, the block is ours.
    primary.standby.store(true, Ordering::Relaxed);
    secondary.standby.store(true, Ordering::Relaxed);
    wait_for("no active builder", SOON, || client.active().is_none()).await;
    wait_for("the hand-back", SOON, || {
        client.bam_state() == BamConnectionState::Disconnected
    })
    .await;
    assert!(client.shreds.load().is_empty());

    // The primary builds and dies: the secondary takes over at once, then the primary is back.
    primary.standby.store(false, Ordering::Relaxed);
    secondary.standby.store(false, Ordering::Relaxed);
    wait_for("the primary", SOON, || client.active() == Some(0)).await;
    primary.end_stream();
    wait_for("the secondary", SOON, || client.active() == Some(1)).await;
    wait_for("the primary back", SOON, || client.active() == Some(0)).await;
    // Once handed back with both standby, taken again once; never again through the deaths.
    wait_for("the bundle stage to see the takeover", SOON, || {
        client.bam_transitions().last() == Some(&Connected)
    })
    .await;
    assert_eq!(
        client.bam_transitions(),
        [
            Disconnected,
            DrainingBlockEngine,
            Connected,
            Disconnected,
            DrainingBlockEngine,
            Connected
        ]
    );
    assert_eq!(primary.proofs(), 2);
    // The secondary never closed.
    assert_eq!(secondary.proofs(), 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn test_set_identity_redoes_both_sessions() {
    let (primary, secondary, client, identity) = two_builders().await;
    let new_identity = Keypair::new();
    let start = Instant::now();
    client.set_identity(&new_identity);
    // At once: under the 125 ms the shortest backoff waits.
    wait_for("the new proofs", SOON, || {
        primary.proofs() == 2 && secondary.proofs() == 2
    })
    .await;
    let redone = start.elapsed();
    assert!(redone < Duration::from_millis(125), "{redone:?}");
    for builder in [&primary, &secondary] {
        assert_eq!(
            builder.proof_pubkeys(),
            [identity.pubkey(), new_identity.pubkey()]
        );
    }
    wait_for("the builder to build", SOON, || {
        client.active() == Some(0) && client.bam_state() == BamConnectionState::Connected
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn test_failed_set_identity_keeps_the_old_identity() {
    let (primary, secondary, client, identity) = two_builders().await;
    // A set-identity that fails before it sets the identity in the ClusterInfo (an updater of
    // the network layer refused the key) never reaches the client.
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!((primary.proofs(), secondary.proofs()), (1, 1));
    assert_eq!(client.active(), Some(0));
    assert_eq!(client.bam_state(), BamConnectionState::Connected);

    // The retry that goes through.
    let new_identity = Keypair::new();
    client.set_identity(&new_identity);
    for builder in [&primary, &secondary] {
        wait_for("the new proof", SOON, || builder.proofs() == 2).await;
        assert_eq!(
            builder.proof_pubkeys(),
            [identity.pubkey(), new_identity.pubkey()]
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn test_no_proof_with_the_old_identity_after_the_switch() {
    let (primary, secondary, client, identity) = two_builders().await;
    // The primary reconnects and waits for its challenge, the old identity's, when the identity
    // switches.
    *primary.challenge_delay.lock().unwrap() = Duration::from_millis(300);
    let challenges = primary.challenges.load(Ordering::Relaxed);
    primary.end_stream();
    wait_for("the primary's challenge", SOON, || {
        primary.challenges.load(Ordering::Relaxed) > challenges
    })
    .await;
    let new_identity = Keypair::new();
    client.set_identity(&new_identity);
    wait_for("the new proofs", SOON, || {
        primary.proofs() == 2 && secondary.proofs() == 2
    })
    .await;
    // Nothing comes after.
    tokio::time::sleep(Duration::from_millis(500)).await;
    for builder in [&primary, &secondary] {
        assert_eq!(
            builder.proof_pubkeys(),
            [identity.pubkey(), new_identity.pubkey()]
        );
    }
    wait_for("the builder to build", SOON, || {
        client.active() == Some(0) && client.bam_state() == BamConnectionState::Connected
    })
    .await;
}

fn batch(seq_id: u32, slot: u64) -> AtomicTxnBatch {
    AtomicTxnBatch {
        seq_id,
        max_schedule_slot: slot,
        packets: vec![yuca_types::Packet {
            data: vec![1, 2, 3].into(),
            meta: Some(yuca_types::Meta {
                size: 3,
                flags: Some(yuca_types::PacketFlags {
                    simple_vote_tx: false,
                    revert_on_error: true,
                }),
            }),
        }],
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn test_batch_round_trip_to_its_session() {
    let (primary, secondary, client, _) = two_builders().await;

    // The active builder's batch goes to the BAM path under an id of the client's.
    primary.send(Resp::MultipleAtomicTxnBatch(MultipleAtomicTxnBatch {
        batches: vec![batch(42, 100), batch(43, 100)],
    }));
    let forwarded = client.batches.recv_timeout(SOON).unwrap();
    assert_eq!(forwarded.batches.len(), 2);
    assert_eq!(forwarded.batches[0].max_schedule_slot, 100);
    assert_eq!(forwarded.batches[0].packets[0].data.as_ref(), [1, 2, 3]);
    let ids = [forwarded.batches[0].seq_id, forwarded.batches[1].seq_id];
    assert_ne!(ids[0], ids[1]);

    // The standby's batch is answered OUTSIDE_LEADER_SLOT at once.
    secondary.send(Resp::MultipleAtomicTxnBatch(MultipleAtomicTxnBatch {
        batches: vec![batch(42, 100)],
    }));
    wait_for("the standby's answer", SOON, || {
        secondary.results().len() == 1
    })
    .await;
    let result = &secondary.results()[0];
    assert_eq!(result.seq_id, 42);
    assert_eq!(
        result.result,
        Some(atomic_txn_batch_result::Result::NotCommitted(
            yuca_types::NotCommitted {
                reason: Some(not_committed::Reason::SchedulingError(
                    yuca_types::SchedulingError::OutsideLeaderSlot as i32
                )),
            }
        ))
    );

    // Results go back under the builder's seq_id, with the residence; the primary switching to
    // standby meanwhile changes nothing for batches it sent while active.
    primary.standby.store(true, Ordering::Relaxed);
    secondary.standby.store(false, Ordering::Relaxed);
    wait_for("the switch", SOON, || client.active() == Some(1)).await;
    for id in ids.into_iter().rev() {
        client
            .outbound
            .send(BamOutboundMessage::AtomicTxnBatchResult(
                bam_types::AtomicTxnBatchResult {
                    seq_id: id,
                    result: Some(bam_types::atomic_txn_batch_result::Result::Committed(
                        bam_types::Committed {
                            transaction_results: vec![bam_types::TransactionCommittedResult {
                                cus_consumed: 300,
                                feepayer_balance_lamports: 5,
                                loaded_accounts_data_size: 10,
                                execution_success: true,
                            }],
                        },
                    )),
                },
            ))
            .await
            .unwrap();
    }
    wait_for("the results", SOON, || primary.results().len() == 2).await;
    let results = primary.results();
    assert_eq!(results[0].seq_id, 43);
    assert_eq!(results[1].seq_id, 42);
    assert!(results.iter().all(|result| result.leader_residence_us > 0));
    assert!(matches!(
        results[0].result,
        Some(atomic_txn_batch_result::Result::Committed(_))
    ));
    // A result for an id the client never gave goes nowhere.
    client
        .outbound
        .send(BamOutboundMessage::AtomicTxnBatchResult(
            bam_types::AtomicTxnBatchResult {
                seq_id: ids[0],
                result: None,
            },
        ))
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(primary.results().len(), 2);
    assert_eq!(secondary.results().len(), 1);
}

/// Runs batch `id` as the BAM scheduler would, committed, unless it was retired.
async fn run(client: &Client, id: u32) {
    if !client.retired.drops(id) {
        send_committed(client, id).await;
    }
}

/// The BAM path's result for batch `id`: committed.
async fn send_committed(client: &Client, id: u32) {
    client
        .outbound
        .send(BamOutboundMessage::AtomicTxnBatchResult(
            bam_types::AtomicTxnBatchResult {
                seq_id: id,
                result: Some(bam_types::atomic_txn_batch_result::Result::Committed(
                    bam_types::Committed {
                        transaction_results: vec![bam_types::TransactionCommittedResult {
                            cus_consumed: 300,
                            feepayer_balance_lamports: 5,
                            loaded_accounts_data_size: 10,
                            execution_success: true,
                        }],
                    },
                )),
            },
        ))
        .await
        .unwrap();
}

fn forwarded_ids(client: &Client) -> Vec<u32> {
    let forwarded = client.batches.recv_timeout(SOON).unwrap();
    forwarded.batches.iter().map(|batch| batch.seq_id).collect()
}

/// The builder serves `slot`: a batch for it reaches the BAM path, so the slot is never
/// reclaimed.
fn serve(client: &Client, builder: &Builder, seq_id: u32, slot: u64) {
    builder.send(Resp::MultipleAtomicTxnBatch(MultipleAtomicTxnBatch {
        batches: vec![batch(seq_id, slot)],
    }));
    client.batches.recv_timeout(SOON).unwrap();
}

fn result_ids(builder: &Builder) -> Vec<u32> {
    builder
        .results()
        .iter()
        .map(|result| result.seq_id)
        .collect()
}

/// A result of a batch that came on a connection closed since never goes out: a batch is answered
/// only on the connection it came on.
#[tokio::test(flavor = "multi_thread")]
async fn test_result_of_a_closed_connection_never_reaches_the_builder() {
    let (builder, client, _) = one_builder().await;
    builder.send(Resp::MultipleAtomicTxnBatch(MultipleAtomicTxnBatch {
        batches: vec![batch(7, 100)],
    }));
    let old = forwarded_ids(&client);

    // The stream ends while the batch runs; its result comes once the builder is back.
    builder.end_stream();
    wait_for("the disconnect", SOON, || {
        client.state(0) == YucaSessionState::Disconnected
    })
    .await;
    wait_for("the builder to build again", SOON, || {
        builder.proofs() == 2 && client.bam_state() == BamConnectionState::Connected
    })
    .await;
    send_committed(&client, old[0]).await;

    // A batch of the new connection: its result goes, the old one before it did not.
    builder.send(Resp::MultipleAtomicTxnBatch(MultipleAtomicTxnBatch {
        batches: vec![batch(8, 100)],
    }));
    let new = forwarded_ids(&client);
    send_committed(&client, new[0]).await;
    wait_for("the result", SOON, || !builder.results().is_empty()).await;
    assert_eq!(result_ids(&builder), [8]);
}

#[tokio::test(flavor = "multi_thread")]
async fn test_switch_mid_slot_retires_the_batches_not_started() {
    let (primary, secondary, client, _) = two_builders().await;

    // The primary's three batches wait in the BAM path; the first has started when the
    // secondary takes over, mid-slot.
    primary.send(Resp::MultipleAtomicTxnBatch(MultipleAtomicTxnBatch {
        batches: vec![batch(1, 100), batch(2, 100), batch(3, 100)],
    }));
    let primary_ids = forwarded_ids(&client);
    assert!(!client.retired.drops(primary_ids[0]));
    // Both build first, so the block stays with the builders on the way.
    secondary.standby.store(false, Ordering::Relaxed);
    wait_for("the secondary active", SOON, || {
        !client.control.status().sessions[1].standby
    })
    .await;
    primary.standby.store(true, Ordering::Relaxed);
    wait_for("the switch", SOON, || client.active() == Some(1)).await;
    assert_eq!(client.bam_state(), BamConnectionState::Connected);

    // The secondary's batch runs; of the primary's, the one running ends, the others never run.
    secondary.send(Resp::MultipleAtomicTxnBatch(MultipleAtomicTxnBatch {
        batches: vec![batch(10, 100)],
    }));
    let secondary_ids = forwarded_ids(&client);
    for &id in &primary_ids[1..] {
        run(&client, id).await;
    }
    run(&client, secondary_ids[0]).await;
    send_committed(&client, primary_ids[0]).await;
    wait_for("the results", SOON, || {
        !primary.results().is_empty() && !secondary.results().is_empty()
    })
    .await;
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(result_ids(&primary), [1]);
    assert_eq!(result_ids(&secondary), [10]);
}

/// A hand-back retires as a switch does: what the builder handed to the BAM path and has not
/// started never runs, even when it builds again before the BAM path drained it.
#[tokio::test(flavor = "multi_thread")]
async fn test_hand_back_retires_the_batches_not_started() {
    let (builder, client, _) = one_builder().await;
    builder.send(Resp::MultipleAtomicTxnBatch(MultipleAtomicTxnBatch {
        batches: vec![batch(1, 100), batch(2, 100)],
    }));
    let before = forwarded_ids(&client);
    assert!(!before.iter().any(|&id| client.retired.drops(id)));

    builder.standby.store(true, Ordering::Relaxed);
    wait_for("the hand-back", SOON, || client.active().is_none()).await;
    builder.standby.store(false, Ordering::Relaxed);
    wait_for("the builder to build again", SOON, || {
        client.bam_state() == BamConnectionState::Connected
    })
    .await;

    builder.send(Resp::MultipleAtomicTxnBatch(MultipleAtomicTxnBatch {
        batches: vec![batch(3, 100)],
    }));
    let after = forwarded_ids(&client);
    for &id in before.iter().chain(&after) {
        run(&client, id).await;
    }
    wait_for("the result", SOON, || !builder.results().is_empty()).await;
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(result_ids(&builder), [3]);
}

#[tokio::test(flavor = "multi_thread")]
async fn test_batch_with_no_active_builder_never_runs() {
    let (builder, client, _) = one_builder().await;
    builder.standby.store(true, Ordering::Relaxed);
    wait_for("no active builder", SOON, || client.active().is_none()).await;
    builder.send(Resp::MultipleAtomicTxnBatch(MultipleAtomicTxnBatch {
        batches: vec![batch(7, 100)],
    }));
    wait_for("the answer", SOON, || builder.results().len() == 1).await;
    assert!(client.batches.try_recv().is_err());

    // Over 8 batches in one message: dropped whole, unanswered.
    builder.standby.store(false, Ordering::Relaxed);
    wait_for("the builder to build", SOON, || {
        client.bam_state() == BamConnectionState::Connected
    })
    .await;
    builder.send(Resp::MultipleAtomicTxnBatch(MultipleAtomicTxnBatch {
        batches: (0..9).map(|seq_id| batch(seq_id, 100)).collect(),
    }));
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(client.batches.try_recv().is_err());
    assert_eq!(builder.results().len(), 1);
}

fn leader_state(slot: u64, remaining: Duration) -> YucaLeaderState {
    YucaLeaderState {
        slot,
        tick: 3,
        slot_cu_budget_remaining: 1_000,
        parent: Some((slot - 1, Hash::new_from_array([7; 32]).into())),
        slot_end: Instant::now() + remaining,
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn test_leader_state_to_the_builder_of_the_slot() {
    let (primary, secondary, client, _) = two_builders().await;
    serve(&client, &primary, 1, 100);
    *client.leader_state.lock().unwrap() = Some(leader_state(100, Duration::from_secs(1)));
    wait_for("the leader state", SOON, || {
        primary.leader_states().len() == 1
    })
    .await;
    let state = &primary.leader_states()[0];
    assert_eq!(state.slot, 100);
    assert_eq!(state.tick, 3);
    assert_eq!(state.slot_cu_budget_remaining, 1_000);
    assert_eq!(state.parent_slot, Some(99));
    assert_eq!(state.parent_block_id, Some(vec![7; 32]));
    assert_eq!(state.atomic_batches_enabled, None);
    let remaining = state.slot_remaining_ns.unwrap();
    assert!(
        remaining > 800_000_000 && remaining <= 1_000_000_000,
        "{remaining}"
    );

    // A switch mid-slot: the slot is neither's any more, the block stays with the builders.
    // Both build first, so the block stays with the builders on the way.
    secondary.standby.store(false, Ordering::Relaxed);
    wait_for("the secondary active", SOON, || {
        !client.control.status().sessions[1].standby
    })
    .await;
    primary.standby.store(true, Ordering::Relaxed);
    wait_for("the switch", SOON, || client.active() == Some(1)).await;
    *client.leader_state.lock().unwrap() = Some(leader_state(100, Duration::from_millis(900)));
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(secondary.leader_states().is_empty());
    assert_eq!(primary.leader_states().len(), 1);
    assert_eq!(client.bam_state(), BamConnectionState::Connected);

    // The next slot is the new active builder's.
    *client.leader_state.lock().unwrap() = Some(leader_state(101, Duration::from_secs(1)));
    wait_for("the next slot", SOON, || {
        secondary.leader_states().len() == 1
    })
    .await;
    assert_eq!(secondary.leader_states()[0].slot, 101);
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(primary.leader_states().len(), 1);
}

/// A builder that becomes active mid-slot takes the block from the next leader slot on: the slot
/// under way stays this validator's, and the builder never gets its leader state.
#[tokio::test(flavor = "multi_thread")]
async fn test_builder_active_mid_slot_builds_from_the_next_slot() {
    let builder = Builder::new(7000);
    builder.standby.store(true, Ordering::Relaxed);
    let addr = start_builder(builder.clone()).await;
    let client = Client::start(&[addr], Keypair::new());
    wait_for("the session", SOON, || {
        client.state(0) == YucaSessionState::Healthy
    })
    .await;
    *client.leader_bank.lock().unwrap() = Some(100);
    *client.leader_state.lock().unwrap() = Some(leader_state(100, Duration::from_secs(1)));
    wait_for("the slot", SOON, || {
        client.leader_state.lock().unwrap().is_none()
    })
    .await;

    builder.standby.store(false, Ordering::Relaxed);
    wait_for("the builder active", SOON, || client.active() == Some(0)).await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(client.bam_transitions(), [BamConnectionState::Disconnected]);

    // The bank completes.
    *client.leader_bank.lock().unwrap() = None;
    wait_for("the takeover", SOON, || {
        client.bam_state() == BamConnectionState::Connected
    })
    .await;
    assert!(builder.leader_states().is_empty());

    *client.leader_bank.lock().unwrap() = Some(101);
    *client.leader_state.lock().unwrap() = Some(leader_state(101, Duration::from_secs(1)));
    wait_for("the next slot", SOON, || builder.leader_states().len() == 1).await;
    assert_eq!(builder.leader_states()[0].slot, 101);
}

/// Under Alpenglow the bank built on the optimistic parent is open with no leader state until
/// ParentReady enables atomic batches, and the stock scheduler commits into it. A builder that
/// becomes active then waits for the slot to end as well, and never gets its leader state.
#[tokio::test(flavor = "multi_thread")]
async fn test_builder_active_in_a_bank_without_leader_state() {
    let builder = Builder::new(7000);
    builder.standby.store(true, Ordering::Relaxed);
    let addr = start_builder(builder.clone()).await;
    let client = Client::start(&[addr], Keypair::new());
    wait_for("the session", SOON, || {
        client.state(0) == YucaSessionState::Healthy
    })
    .await;
    *client.leader_bank.lock().unwrap() = Some(100);

    builder.standby.store(false, Ordering::Relaxed);
    wait_for("the builder active", SOON, || client.active() == Some(0)).await;
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(client.bam_transitions(), [BamConnectionState::Disconnected]);

    // ParentReady: the slot's first leader state.
    *client.leader_state.lock().unwrap() = Some(leader_state(100, Duration::from_secs(1)));
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(builder.leader_states().is_empty());
    assert_eq!(client.bam_transitions(), [BamConnectionState::Disconnected]);

    *client.leader_bank.lock().unwrap() = None;
    wait_for("the takeover", SOON, || {
        client.bam_state() == BamConnectionState::Connected
    })
    .await;
    *client.leader_bank.lock().unwrap() = Some(101);
    *client.leader_state.lock().unwrap() = Some(leader_state(101, Duration::from_secs(1)));
    wait_for("the next slot", SOON, || builder.leader_states().len() == 1).await;
    assert_eq!(builder.leader_states()[0].slot, 101);
}

/// A set-identity mid-slot hands the block back as it closes the sessions; the stock path builds
/// the rest of the slot. The builder, active again with the new identity, takes the block once
/// the slot is over and builds from the next one.
#[tokio::test(flavor = "multi_thread")]
async fn test_set_identity_mid_slot_builds_from_the_next_slot() {
    let (builder, client, _) = one_builder().await;
    *client.leader_bank.lock().unwrap() = Some(100);
    *client.leader_state.lock().unwrap() = Some(leader_state(100, Duration::from_secs(1)));
    wait_for("the leader state", SOON, || {
        builder.leader_states().len() == 1
    })
    .await;

    client.set_identity(&Keypair::new());
    wait_for("the new proof", SOON, || builder.proofs() == 2).await;
    wait_for("the builder active", SOON, || client.active() == Some(0)).await;
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(client.bam_state(), BamConnectionState::Disconnected);
    *client.leader_state.lock().unwrap() = Some(leader_state(100, Duration::from_millis(900)));
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(builder.leader_states().len(), 1);
    assert_eq!(client.bam_state(), BamConnectionState::Disconnected);

    *client.leader_bank.lock().unwrap() = None;
    wait_for("the takeover", SOON, || {
        client.bam_state() == BamConnectionState::Connected
    })
    .await;
    *client.leader_bank.lock().unwrap() = Some(101);
    *client.leader_state.lock().unwrap() = Some(leader_state(101, Duration::from_secs(1)));
    wait_for("the next slot", SOON, || builder.leader_states().len() == 2).await;
    assert_eq!(builder.leader_states()[1].slot, 101);
}

fn bundle(packets: usize) -> TeedBundle {
    sized_bundle(packets, 16)
}

fn sized_bundle(packets: usize, size: usize) -> TeedBundle {
    teed(PacketBatch::from(
        (0..packets)
            .map(|i| BytesPacket::from_bytes(None, vec![i as u8 + 1; size]))
            .collect::<Vec<_>>(),
    ))
}

/// A bundle as the Block Engine stage tees it, received now.
fn teed(batch: PacketBatch) -> TeedBundle {
    TeedBundle {
        bundle: PacketBundle::new(batch),
        received: Instant::now(),
        be_rx_delay_us: 0,
    }
}

/// Transaction v1 goes up to 4096 bytes both ways: a Block Engine bundle to the builder, a
/// builder batch to the BAM path. Anything else stops at 1232.
#[tokio::test(flavor = "multi_thread")]
async fn test_v1_transactions_up_to_4096_bytes() {
    let (builder, client, _) = one_builder().await;
    wait_for("the bundle stream", SOON, || {
        !builder.bundle_messages().is_empty()
    })
    .await;
    let mut v1 = vec![9u8; MAX_TRANSACTION_SIZE];
    v1[0] = V1_PREFIX;

    client
        .bundles
        .send(sized_bundle(1, PACKET_DATA_SIZE + 1))
        .await
        .unwrap();
    client
        .bundles
        .send(teed(PacketBatch::from(vec![BytesPacket::from_bytes(
            None,
            v1.clone(),
        )])))
        .await
        .unwrap();
    wait_for("the bundle", SOON, || builder.bundle_messages().len() == 2).await;
    match &builder.bundle_messages()[1] {
        forward_bundles_message::Msg::ForwardedBundle(bundle) => {
            assert_eq!(bundle.packets.len(), 1);
            assert_eq!(bundle.packets[0].data.as_ref(), v1);
            assert_eq!(
                bundle.packets[0].meta.as_ref().unwrap().size,
                MAX_TRANSACTION_SIZE as u64
            );
        }
        other => panic!("{other:?}"),
    }

    let mut batch = batch(1, 100);
    batch.packets[0].data = v1.clone().into();
    batch.packets[0].meta.as_mut().unwrap().size = MAX_TRANSACTION_SIZE as u64;
    builder.send(Resp::MultipleAtomicTxnBatch(MultipleAtomicTxnBatch {
        batches: vec![batch],
    }));
    let forwarded = client.batches.recv_timeout(SOON).unwrap();
    assert_eq!(forwarded.batches[0].packets[0].data.as_ref(), v1);
}

#[tokio::test(flavor = "multi_thread")]
async fn test_bundles_tee_to_the_active_builder() {
    let (primary, secondary, client, _) = two_builders().await;
    let block_builder = Pubkey::new_unique();
    client.fee_info.store(Arc::new(BlockBuilderFeeInfo {
        block_builder,
        block_builder_commission: 5,
    }));

    // Each session opened its stream with its own proof.
    for builder in [&primary, &secondary] {
        wait_for("the bundle stream", SOON, || {
            !builder.bundle_messages().is_empty()
        })
        .await;
        let proof = builder.proofs.lock().unwrap()[0].clone();
        assert_eq!(
            builder.bundle_messages()[0],
            forward_bundles_message::Msg::AuthProof(proof)
        );
    }

    client.bundles.send(bundle(2)).await.unwrap();
    // Malformed: over 5 packets, or none.
    client.bundles.send(bundle(6)).await.unwrap();
    client.bundles.send(bundle(0)).await.unwrap();
    client.bundles.send(bundle(1)).await.unwrap();
    wait_for("the bundles", SOON, || primary.bundle_messages().len() == 3).await;
    let bundles: Vec<ForwardedBundle> = primary.bundle_messages()[1..]
        .iter()
        .map(|msg| match msg {
            forward_bundles_message::Msg::ForwardedBundle(bundle) => bundle.clone(),
            other => panic!("{other:?}"),
        })
        .collect();
    assert_eq!(bundles[0].packets.len(), 2);
    assert_eq!(bundles[1].packets.len(), 1);
    assert!(bundles[1].bundle_id > bundles[0].bundle_id);
    assert_eq!(bundles[0].commission, 5);
    assert_eq!(bundles[0].commission_pubkey, block_builder.to_string());
    let packet = &bundles[0].packets[1];
    assert_eq!(packet.data.as_ref(), [2; 16]);
    let meta = packet.meta.as_ref().unwrap();
    assert_eq!(meta.size, 16);
    assert!(meta.flags.as_ref().unwrap().revert_on_error);
    assert!(!meta.flags.as_ref().unwrap().simple_vote_tx);
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(secondary.bundle_messages().len(), 1);

    // No active builder: dropped.
    primary.standby.store(true, Ordering::Relaxed);
    wait_for("no active builder", SOON, || client.active().is_none()).await;
    client.bundles.send(bundle(1)).await.unwrap();
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(primary.bundle_messages().len(), 3);
    assert_eq!(secondary.bundle_messages().len(), 1);
}

/// The BAM path runs no batch of a slot before the tip crank, and cranks only with the block
/// builder the Block Engine reports. Until one is known no builder is active: the block, the TPU
/// and the leader state stay this validator's, the slot under way included.
#[tokio::test(flavor = "multi_thread")]
async fn test_no_block_builder_no_takeover() {
    let builder = Builder::new(7000);
    let addr = start_builder(builder.clone()).await;
    let client =
        Client::start_with_fee_info(&[addr], Keypair::new(), BlockBuilderFeeInfo::default());
    wait_for("the session", SOON, || {
        client.state(0) == YucaSessionState::Healthy
    })
    .await;
    *client.leader_bank.lock().unwrap() = Some(100);
    *client.leader_state.lock().unwrap() = Some(leader_state(100, Duration::from_secs(1)));
    builder.send(Resp::MultipleAtomicTxnBatch(MultipleAtomicTxnBatch {
        batches: vec![batch(7, 100)],
    }));
    wait_for("the answer", SOON, || builder.results().len() == 1).await;
    assert_eq!(client.active(), None);
    assert_eq!(client.bam_state(), BamConnectionState::Disconnected);
    assert_eq!(**client.bam_tpu_info.load(), None);
    assert!(builder.leader_states().is_empty());
    assert!(client.batches.try_recv().is_err());

    // The Block Engine reports one: the builder takes the block once the slot is over, and gets
    // the leader state of the next.
    client.fee_info.store(Arc::new(BlockBuilderFeeInfo {
        block_builder: Pubkey::new_unique(),
        block_builder_commission: 5,
    }));
    wait_for("the builder active", SOON, || client.active() == Some(0)).await;
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(client.bam_state(), BamConnectionState::Disconnected);
    *client.leader_bank.lock().unwrap() = None;
    wait_for("the builder to build", SOON, || {
        client.bam_state() == BamConnectionState::Connected
    })
    .await;
    assert!(builder.leader_states().is_empty());
    *client.leader_bank.lock().unwrap() = Some(101);
    *client.leader_state.lock().unwrap() = Some(leader_state(101, Duration::from_secs(1)));
    wait_for("the leader state", SOON, || {
        builder.leader_states().len() == 1
    })
    .await;
    assert_eq!(builder.leader_states()[0].slot, 101);
}

/// The bundles `builder` got, in order: their ids and the streams they came on.
fn bundles_by_stream(builder: &Builder) -> Vec<(u64, u64)> {
    builder
        .bundle_stream_messages()
        .into_iter()
        .filter_map(|(stream, msg)| match msg {
            forward_bundles_message::Msg::ForwardedBundle(bundle) => {
                Some((bundle.bundle_id, stream))
            }
            forward_bundles_message::Msg::AuthProof(_)
            | forward_bundles_message::Msg::ForwardedTransactions(_) => None,
        })
        .collect()
}

fn bundle_ids(builder: &Builder) -> Vec<u64> {
    bundles_by_stream(builder)
        .into_iter()
        .map(|(id, _)| id)
        .collect()
}

#[tokio::test(flavor = "multi_thread")]
async fn test_bundle_burst_waits_for_the_builder_window() {
    let (builder, client, _) = one_builder().await;
    wait_for("the bundle stream", SOON, || {
        !builder.bundle_messages().is_empty()
    })
    .await;

    // A Block Engine burst while the builder reads nothing: what its 64 KiB window takes goes,
    // the rest waits, none dropped.
    builder.hold_bundles.store(true, Ordering::Relaxed);
    tokio::time::sleep(Duration::from_millis(20)).await;
    const BURST: u64 = 200;
    for _ in 0..BURST {
        client.bundles.send(sized_bundle(3, 700)).await.unwrap();
    }
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(bundle_ids(&builder).is_empty());

    // The window back: all of them, in order.
    builder.hold_bundles.store(false, Ordering::Relaxed);
    wait_for("the burst", SOON, || {
        bundle_ids(&builder).len() as u64 == BURST
    })
    .await;
    assert_eq!(bundle_ids(&builder), (0..BURST).collect::<Vec<_>>());
}

/// Sends a bundle and waits for `builder` to get it: the stream it came on.
async fn bundle_on_its_stream(client: &Client, builder: &Builder) -> u64 {
    let before = bundles_by_stream(builder).len();
    client.bundles.send(bundle(1)).await.unwrap();
    wait_for("the bundle", SOON, || {
        bundles_by_stream(builder).len() == before + 1
    })
    .await;
    bundles_by_stream(builder)[before].1
}

#[tokio::test(flavor = "multi_thread")]
async fn test_bundle_streams_round_robin_and_reopened() {
    const STREAMS: usize = 4;
    let builder = Builder::new(7000);
    let addr = start_builder(builder.clone()).await;
    let client = Client::start_with_bundle_streams(&[addr], Keypair::new(), STREAMS);
    wait_for("the builder to build", SOON, || {
        client.bam_state() == BamConnectionState::Connected
    })
    .await;

    // Each stream opened with the session's proof.
    let proof = forward_bundles_message::Msg::AuthProof(builder.proofs.lock().unwrap()[0].clone());
    wait_for("the bundle streams", SOON, || {
        builder.bundle_messages().len() == STREAMS
    })
    .await;
    let mut streams: Vec<_> = builder
        .bundle_stream_messages()
        .into_iter()
        .map(|(stream, msg)| {
            assert_eq!(msg, proof);
            stream
        })
        .collect();
    streams.sort();
    assert_eq!(streams, [0, 1, 2, 3]);

    // Round robin: each stream in turn, the same turn again.
    let mut turn = Vec::new();
    for _ in 0..2 * STREAMS {
        turn.push(bundle_on_its_stream(&client, &builder).await);
    }
    let mut first = turn[..STREAMS].to_vec();
    first.sort();
    assert_eq!(first, [0, 1, 2, 3], "{turn:?}");
    assert_eq!(turn[..STREAMS], turn[STREAMS..], "{turn:?}");

    // The builder ends one: it opens again with the proof, a second later, and takes its turn.
    let ended = turn[0];
    *builder.end_bundle_stream.lock().unwrap() = Some(ended);
    let ended_at = Instant::now();
    // Until then, the bundles go round the other streams, none lost on the ended one.
    tokio::time::sleep(Duration::from_millis(100)).await;
    let mut turn = Vec::new();
    for _ in 0..STREAMS {
        turn.push(bundle_on_its_stream(&client, &builder).await);
    }
    assert!(!turn.contains(&ended), "{turn:?}");
    wait_for("the stream again", SOON, || {
        builder.bundle_streams_opened.load(Ordering::Relaxed) == STREAMS as u64 + 1
    })
    .await;
    assert!(ended_at.elapsed() >= Duration::from_millis(900));
    wait_for("its proof", SOON, || {
        builder
            .bundle_stream_messages()
            .contains(&(STREAMS as u64, proof.clone()))
    })
    .await;
    tokio::time::sleep(Duration::from_millis(50)).await;
    let mut turn = Vec::new();
    for _ in 0..STREAMS {
        turn.push(bundle_on_its_stream(&client, &builder).await);
    }
    turn.sort();
    let mut open: Vec<u64> = (0..=STREAMS as u64).filter(|s| *s != ended).collect();
    open.sort();
    assert_eq!(turn, open);
    // None lost on the way.
    assert_eq!(
        bundle_ids(&builder),
        (0..4 * STREAMS as u64).collect::<Vec<_>>()
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn test_admin_rpc_reconnect_disable_enable() {
    let (builder, client, _) = one_builder().await;
    let same = YucaBuilder::parse(&builder_addr(&client)).unwrap();

    // The same address again reconnects, without the backoff.
    client.control.update(None, Some((0, same))).unwrap();
    wait_for("the reconnect", SOON, || builder.proofs() == 2).await;

    // Disabled: closed, the block ours at once, nothing connects.
    client.control.update(Some(false), None).unwrap();
    wait_for("the hand-back", SOON, || {
        client.bam_state() == BamConnectionState::Disconnected
            && client.state(0) == YucaSessionState::Disconnected
    })
    .await;
    tokio::time::sleep(Duration::from_millis(1500)).await;
    assert_eq!(builder.proofs(), 2);

    client.control.update(Some(true), None).unwrap();
    wait_for("the builder to build", SOON, || {
        client.bam_state() == BamConnectionState::Connected
    })
    .await;
    assert_eq!(builder.proofs(), 3);

    // A second builder added at run time.
    let secondary = Builder::new(8000);
    secondary.standby.store(true, Ordering::Relaxed);
    let addr = start_builder(secondary.clone()).await;
    client
        .control
        .update(
            None,
            Some((1, YucaBuilder::parse(&addr.to_string()).unwrap())),
        )
        .unwrap();
    wait_for("the secondary", SOON, || {
        client.state(1) == YucaSessionState::Healthy
    })
    .await;
    assert_eq!(client.active(), Some(0));
}

fn builder_addr(client: &Client) -> String {
    client.control.config().builders[0].url.clone()
}

/// A signed transfer, serialized, whose first signature is sampled in a slot report (its first
/// byte under 4) or not, as asked.
fn transaction(sampled: bool) -> (Vec<u8>, Signature) {
    let payer = Keypair::new();
    (0..)
        .map(|lamports| {
            solana_system_transaction::transfer(
                &payer,
                &Pubkey::new_unique(),
                lamports,
                Hash::default(),
            )
        })
        .find(|transaction| (transaction.signatures[0].as_ref()[0] < 4) == sampled)
        .map(|transaction| {
            (
                bincode::serialize(&transaction).unwrap(),
                transaction.signatures[0],
            )
        })
        .unwrap()
}

/// What sigverify hands the banking stage, through the tap: each packet with its flags.
fn tee_packets(client: &Client, packets: Vec<(Vec<u8>, PacketFlags)>) {
    let packets = packets
        .into_iter()
        .map(|(data, flags)| {
            let mut packet = BytesPacket::from_bytes(None, data);
            packet.meta_mut().flags |= flags;
            packet
        })
        .collect::<Vec<_>>();
    client.txn_tap.tee(&Arc::new(PacketBatch::from(packets)));
}

/// The standalone transactions go to the builder only while its heartbeats say it takes them;
/// until then this validator's own TPU packets are dropped before sigverify, as under BAM.
#[tokio::test(flavor = "multi_thread")]
async fn test_transactions_forwarded_only_to_a_builder_that_takes_them() {
    let (builder, client, _) = one_builder().await;
    // The proof offers both capabilities, on every stream.
    let proof = builder.proofs.lock().unwrap()[0].clone();
    assert_eq!(proof.capabilities, 3);
    wait_for("the bundle stream", SOON, || {
        !builder.bundle_messages().is_empty()
    })
    .await;
    serve(&client, &builder, 1, 100);
    *client.leader_state.lock().unwrap() = Some(leader_state(100, Duration::from_millis(10)));
    wait_for("the leader state", SOON, || {
        builder.leader_states().len() == 1
    })
    .await;
    let slot_end = Instant::now();

    // A builder that says nothing of capabilities: counted as dropped here, nothing sent.
    let none = PacketFlags::empty();
    let (first, _) = transaction(false);
    tee_packets(&client, vec![(first.clone(), none)]);
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(!client.control.forwards_txns());
    assert_eq!(builder.bundle_messages().len(), 1);

    // It takes forwarded transactions, and no slot report.
    builder.capabilities.store(1, Ordering::Relaxed);
    wait_for("the forwarding", SOON, || client.control.forwards_txns()).await;

    // More than 20 slots before the leader window nothing goes to it.
    *client.leader_window.lock().unwrap() = LeaderWindow::Outside;
    tokio::time::sleep(Duration::from_millis(20)).await;
    tee_packets(&client, vec![(first.clone(), none)]);
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(builder.bundle_messages().len(), 1);
    // From the run-up, 20 slots before the window, they do.
    *client.leader_window.lock().unwrap() = LeaderWindow::Ahead;
    tokio::time::sleep(Duration::from_millis(20)).await;
    let (second, _) = transaction(false);
    let (vote, _) = transaction(false);
    let (discarded, _) = transaction(false);
    tee_packets(
        &client,
        vec![
            (first.clone(), none),
            (second.clone(), BLOCK_ENGINE_PACKET),
            (vote, PacketFlags::SIMPLE_VOTE_TX),
            (discarded, PacketFlags::DISCARD),
            // No transaction.
            (vec![7; 40], none),
            // Over a packet.
            (vec![7; PACKET_DATA_SIZE + 1], none),
        ],
    );
    wait_for("the transactions", SOON, || {
        builder.forwarded_txns().len() == 2
    })
    .await;
    let txns = builder.forwarded_txns();
    assert_eq!(txns[0].data, first);
    assert_eq!(txns[0].source, TxnSource::SourceQuic as i32);
    assert_eq!(txns[1].data, second);
    assert_eq!(txns[1].source, TxnSource::SourceBlockEngine as i32);
    assert!(
        txns.iter()
            .all(|txn| txn.age_us > 0 && txn.age_us < 3_000_000)
    );
    // One message took both.
    assert_eq!(builder.bundle_messages().len(), 2);

    // A burst goes 32 a message, none lost, in order.
    let burst: Vec<Vec<u8>> = (0..70).map(|_| transaction(false).0).collect();
    tee_packets(
        &client,
        burst.iter().map(|data| (data.clone(), none)).collect(),
    );
    wait_for("the burst", SOON, || builder.forwarded_txns().len() == 72).await;
    let sent: Vec<Vec<u8>> = builder.forwarded_txns()[2..]
        .iter()
        .map(|txn| txn.data.clone())
        .collect();
    assert_eq!(sent, burst);
    assert!(builder.bundle_messages().iter().all(|msg| match msg {
        forward_bundles_message::Msg::ForwardedTransactions(txns) =>
            (1..=32).contains(&txns.txns.len()),
        _ => true,
    }));

    // It stops taking them: nothing more goes, and the TPU packets are dropped again.
    builder.capabilities.store(0, Ordering::Relaxed);
    wait_for("the forwarding off", SOON, || {
        !client.control.forwards_txns()
    })
    .await;
    tee_packets(&client, vec![(first, none)]);
    // The block handed back: nothing is copied, the stock path packs it.
    builder.standby.store(true, Ordering::Relaxed);
    wait_for("the hand-back", SOON, || {
        client.bam_state() == BamConnectionState::Disconnected
    })
    .await;
    tokio::time::sleep(Duration::from_millis(100)).await;
    tee_packets(&client, vec![(second, none)]);

    // No report of the slot went to a builder that never said it takes one.
    tokio::time::sleep(
        (slot_end + Duration::from_millis(1300)).saturating_duration_since(Instant::now()),
    )
    .await;
    assert_eq!(builder.forwarded_txns().len(), 72);
    assert!(builder.slot_reports().is_empty());
}

/// Each leader slot a builder owns gets one report, a second after its end, with what the client
/// counted in it; the results carry how long each batch waited for its dispatch.
#[tokio::test(flavor = "multi_thread")]
async fn test_slot_report_and_result_waits() {
    let builder = Builder::new(7000);
    builder.capabilities.store(3, Ordering::Relaxed);
    let addr = start_builder(builder.clone()).await;
    let client = Client::start(&[addr], Keypair::new());
    wait_for("the forwarding", SOON, || client.control.forwards_txns()).await;
    client.led(100).await;
    wait_for("the bundle stream", SOON, || {
        !builder.bundle_messages().is_empty()
    })
    .await;

    let remaining = Duration::from_millis(400);
    *client.leader_state.lock().unwrap() = Some(leader_state(100, remaining));
    wait_for("the leader state", SOON, || {
        builder.leader_states().len() == 1
    })
    .await;
    let slot_end = Instant::now() + remaining;

    builder.send(Resp::MultipleAtomicTxnBatch(MultipleAtomicTxnBatch {
        batches: vec![batch(42, 100), batch(43, 100)],
    }));
    let ids = forwarded_ids(&client);
    // The scheduler: the slot opens, the first batch is put off once, then dispatched. The
    // second never is.
    tokio::time::sleep(Duration::from_millis(20)).await;
    let slot_ready = Instant::now();
    tokio::time::sleep(Duration::from_millis(10)).await;
    let deferred = Instant::now();
    tokio::time::sleep(Duration::from_millis(10)).await;
    assert!(client.waits.on());
    client.waits.dispatched(
        ids[0],
        BatchWait {
            dispatched: Instant::now(),
            slot_ready: Some(slot_ready),
            deferred: Some(deferred),
        },
    );
    send_committed(&client, ids[0]).await;
    client
        .outbound
        .send(BamOutboundMessage::AtomicTxnBatchResult(
            bam_types::AtomicTxnBatchResult {
                seq_id: ids[1],
                result: None,
            },
        ))
        .await
        .unwrap();
    wait_for("the results", SOON, || builder.results().len() == 2).await;
    let results = builder.results();
    let (ran, refused) = (&results[0], &results[1]);
    assert_eq!((ran.seq_id, refused.seq_id), (42, 43));
    assert!(ran.leader_not_ready_us >= 20_000, "{ran:?}");
    assert!(ran.leader_head_us >= 10_000, "{ran:?}");
    assert!(
        ran.leader_queue_us >= ran.leader_not_ready_us + ran.leader_head_us + 10_000,
        "{ran:?}"
    );
    assert!(ran.leader_residence_us >= ran.leader_queue_us, "{ran:?}");
    // Never dispatched: the whole wait up to its result, none of it told apart.
    assert!(refused.leader_queue_us >= 40_000, "{refused:?}");
    assert_eq!(
        (refused.leader_not_ready_us, refused.leader_head_us),
        (0, 0)
    );

    // One bundle forwarded, one malformed; one transaction from the Block Engine, one from
    // the TPU and sampled.
    let aged = TeedBundle {
        received: Instant::now() - Duration::from_millis(30),
        be_rx_delay_us: 777,
        ..bundle(1)
    };
    client.bundles.send(aged).await.unwrap();
    client.bundles.send(bundle(6)).await.unwrap();
    wait_for("the bundle", SOON, || builder.bundle_messages().len() == 2).await;
    match &builder.bundle_messages()[1] {
        forward_bundles_message::Msg::ForwardedBundle(bundle) => {
            assert_eq!(bundle.be_rx_delay_us, 777);
            assert!((30_000..3_000_000).contains(&bundle.hold_us), "{bundle:?}");
        }
        other => panic!("{other:?}"),
    }
    let (unsampled, _) = transaction(false);
    let (sampled, signature) = transaction(true);
    tee_packets(
        &client,
        vec![
            (unsampled, BLOCK_ENGINE_PACKET),
            (sampled, PacketFlags::empty()),
        ],
    );

    wait_for("the report", SOON, || !builder.slot_reports().is_empty()).await;
    let (at, report) = builder.slot_reports().remove(0);
    assert!(at >= slot_end + Duration::from_secs(1) - Duration::from_millis(50));
    assert_eq!(report.slot, 100);
    assert_eq!(report.local_held, [0, 1, 0, 0, 1, 0]);
    assert_eq!((report.be_bundles_rx, report.be_packets_rx), (2, 1));
    assert_eq!(report.bundles_forwarded, 1);
    assert_eq!(report.bundles_dropped, [0, 0, 1]);
    assert_eq!((report.txns_forwarded, report.txns_fwd_dropped), (2, 0));
    // Received, accepted, scheduled, landed, unlanded, kept past the slot's end.
    assert_eq!(report.batches, [2, 2, 1, 1, 1, 0]);
    assert_eq!(report.wait_us[5], u64::from(ran.leader_not_ready_us));
    assert_eq!(report.wait_us[4], u64::from(ran.leader_head_us));
    assert_eq!(
        report.wait_us.iter().sum::<u64>(),
        u64::from(ran.leader_queue_us + refused.leader_queue_us)
    );
    assert_eq!(report.head_conflict, [0, 0, 0]);
    assert!(
        report.last_ingress_lead_us > 0 && report.last_ingress_lead_us <= 400_000,
        "{report:?}"
    );
    assert_eq!(report.dropped_sampled, 1);
    assert_eq!(report.dropped_sigs, [signature.as_ref().to_vec()]);

    // Once per slot.
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(builder.slot_reports().len(), 1);
}

/// A batch for a slot whose bank is not open yet waits in the client and goes to the BAM path,
/// which would run it at once, only when that slot's bank opens: the proof says so, so the
/// builder may send a slot's batches before the slot.
#[tokio::test(flavor = "multi_thread")]
async fn test_batch_for_a_later_slot_waits_for_its_bank() {
    let (builder, client, _) = one_builder().await;
    assert!(builder.proofs.lock().unwrap()[0].holds_later_slot_batches);

    // Slot 101 is open. The batches of 101 go on; those of 102 and 103 wait, and so does a
    // second one of 102, behind the first.
    *client.leader_bank.lock().unwrap() = Some(101);
    builder.send(Resp::MultipleAtomicTxnBatch(MultipleAtomicTxnBatch {
        batches: vec![batch(1, 101), batch(2, 102), batch(3, 103), batch(4, 101)],
    }));
    builder.send(Resp::MultipleAtomicTxnBatch(MultipleAtomicTxnBatch {
        batches: vec![batch(5, 102)],
    }));
    let slots = |forwarded: &bam_types::MultipleAtomicTxnBatch| -> Vec<u64> {
        forwarded
            .batches
            .iter()
            .map(|batch| batch.max_schedule_slot)
            .collect()
    };
    assert_eq!(
        slots(&client.batches.recv_timeout(SOON).unwrap()),
        [101, 101]
    );
    // Through the end of 101 and the gap before 102.
    tokio::time::sleep(Duration::from_millis(50)).await;
    *client.leader_bank.lock().unwrap() = None;
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(client.batches.try_recv().is_err());
    assert!(builder.results().is_empty());

    // 102 opens: its two batches go, in the order they came; 103's still waits.
    *client.leader_bank.lock().unwrap() = Some(102);
    let first = client.batches.recv_timeout(SOON).unwrap();
    let second = client.batches.recv_timeout(SOON).unwrap();
    assert_eq!((slots(&first), slots(&second)), (vec![102], vec![102]));
    send_committed(&client, second.batches[0].seq_id).await;
    send_committed(&client, first.batches[0].seq_id).await;
    wait_for("the results", SOON, || builder.results().len() == 2).await;
    assert_eq!(result_ids(&builder), [5, 2]);
    // The wait for the slot is in the batch's times at the leader.
    assert!(builder.results()[1].leader_queue_us >= 100_000);
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(client.batches.try_recv().is_err());

    // 103 is skipped: with 104 open its batch goes to the BAM path, which refuses it.
    *client.leader_bank.lock().unwrap() = Some(104);
    assert_eq!(slots(&client.batches.recv_timeout(SOON).unwrap()), [103]);

    // A slot that never opens: answered once the wait is over. One for a slot already seen
    // goes on at once, bank open or not.
    *client.leader_bank.lock().unwrap() = None;
    let sent = Instant::now();
    builder.send(Resp::MultipleAtomicTxnBatch(MultipleAtomicTxnBatch {
        batches: vec![batch(6, 105), batch(7, 104)],
    }));
    assert_eq!(slots(&client.batches.recv_timeout(SOON).unwrap()), [104]);
    wait_for("the answer", SOON, || builder.results().len() == 3).await;
    assert!(sent.elapsed() >= Duration::from_millis(1900));
    let result = &builder.results()[2];
    assert_eq!(result.seq_id, 6);
    assert!(result.leader_queue_us >= 1_900_000, "{result:?}");
    assert_eq!(
        result.result,
        Some(atomic_txn_batch_result::Result::NotCommitted(
            yuca_types::NotCommitted {
                reason: Some(not_committed::Reason::SchedulingError(
                    yuca_types::SchedulingError::OutsideLeaderSlot as i32
                )),
            }
        ))
    );
    assert!(client.batches.try_recv().is_err());
}

/// A batch waiting for its slot goes nowhere once its builder stops building: answered as any
/// batch of a builder that is not the active one, or dropped with its connection.
#[tokio::test(flavor = "multi_thread")]
async fn test_batch_waiting_for_its_slot_when_its_builder_stops() {
    let (primary, secondary, client, _) = two_builders().await;
    primary.send(Resp::MultipleAtomicTxnBatch(MultipleAtomicTxnBatch {
        batches: vec![batch(1, 101)],
    }));
    tokio::time::sleep(Duration::from_millis(50)).await;
    // Both build first, so the block stays with the builders on the way.
    secondary.standby.store(false, Ordering::Relaxed);
    wait_for("the secondary active", SOON, || {
        !client.control.status().sessions[1].standby
    })
    .await;
    primary.standby.store(true, Ordering::Relaxed);
    wait_for("the switch", SOON, || client.active() == Some(1)).await;
    wait_for("the answer", SOON, || primary.results().len() == 1).await;
    assert_eq!(result_ids(&primary), [1]);

    // The secondary's waits, and goes with its connection: its slot opens to nothing.
    secondary.send(Resp::MultipleAtomicTxnBatch(MultipleAtomicTxnBatch {
        batches: vec![batch(2, 101)],
    }));
    tokio::time::sleep(Duration::from_millis(50)).await;
    secondary.end_stream();
    wait_for("the disconnect", SOON, || {
        client.state(1) != YucaSessionState::Healthy
    })
    .await;
    *client.leader_bank.lock().unwrap() = Some(101);
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(client.batches.try_recv().is_err());
    assert!(secondary.results().is_empty());
}

fn outside_leader_slot(result: &yuca_types::AtomicTxnBatchResult) -> bool {
    result.result
        == Some(atomic_txn_batch_result::Result::NotCommitted(
            yuca_types::NotCommitted {
                reason: Some(not_committed::Reason::SchedulingError(
                    yuca_types::SchedulingError::OutsideLeaderSlot as i32,
                )),
            },
        ))
}

/// A slot the builder sent nothing for 40 ms after its leader state is taken back with the rest
/// of its leader window: the stock path packs them, the batches handed over before are retired,
/// and the builder's batches for the window are answered OUTSIDE_LEADER_SLOT, never run. The next
/// window is the builder's again.
#[tokio::test(flavor = "multi_thread")]
async fn test_slot_without_a_batch_reclaimed_with_its_window() {
    let (builder, client, _) = one_builder().await;
    // A batch of an earlier slot, handed to the BAM path and not started.
    builder.send(Resp::MultipleAtomicTxnBatch(MultipleAtomicTxnBatch {
        batches: vec![batch(1, 100)],
    }));
    let earlier = forwarded_ids(&client)[0];

    let opened = Instant::now();
    *client.leader_state.lock().unwrap() = Some(leader_state(104, Duration::from_millis(400)));
    wait_for("the reclaim", SOON, || {
        client.bam_state() == BamConnectionState::Disconnected
    })
    .await;
    assert!(opened.elapsed() >= Duration::from_millis(40));
    assert_eq!(builder.leader_states().len(), 1);
    assert!(client.retired.drops(earlier));

    // Late for 104, early for 106: refused at once, never run.
    builder.send(Resp::MultipleAtomicTxnBatch(MultipleAtomicTxnBatch {
        batches: vec![batch(2, 104)],
    }));
    builder.send(Resp::MultipleAtomicTxnBatch(MultipleAtomicTxnBatch {
        batches: vec![batch(3, 106)],
    }));
    wait_for("the answers", SOON, || builder.results().len() == 2).await;
    assert_eq!(result_ids(&builder), [2, 3]);
    assert!(builder.results().iter().all(outside_leader_slot));

    // The rest of the window is this validator's: no leader state goes, the block stays here.
    *client.leader_state.lock().unwrap() = Some(leader_state(105, Duration::from_millis(400)));
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(builder.leader_states().len(), 1);
    assert_eq!(client.bam_state(), BamConnectionState::Disconnected);
    assert!(client.batches.try_recv().is_err());

    // A leader state past the window: the builder takes the block again.
    *client.leader_state.lock().unwrap() = Some(leader_state(108, Duration::from_millis(400)));
    wait_for("the takeover", SOON, || {
        client.bam_state() == BamConnectionState::Connected
    })
    .await;
}

/// The reclaim ends with the leader window, a leader state past it or not.
#[tokio::test(flavor = "multi_thread")]
async fn test_reclaim_ends_with_the_leader_window() {
    let (builder, client, _) = one_builder().await;
    *client.leader_state.lock().unwrap() = Some(leader_state(104, Duration::from_millis(400)));
    wait_for("the reclaim", SOON, || {
        client.bam_state() == BamConnectionState::Disconnected
    })
    .await;
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(client.bam_state(), BamConnectionState::Disconnected);
    *client.leader_window.lock().unwrap() = LeaderWindow::Outside;
    wait_for("the takeover", SOON, || {
        client.bam_state() == BamConnectionState::Connected
    })
    .await;
    assert_eq!(builder.leader_states().len(), 1);
}

/// Back-to-back windows: the reclaim ends with the window it took back as the next one's run-up
/// starts, so the builder owns the block again before the next window opens.
#[tokio::test(flavor = "multi_thread")]
async fn test_reclaim_ends_before_a_back_to_back_window() {
    let (_builder, client, _) = one_builder().await;
    *client.leader_state.lock().unwrap() = Some(leader_state(104, Duration::from_millis(400)));
    wait_for("the reclaim", SOON, || {
        client.bam_state() == BamConnectionState::Disconnected
    })
    .await;
    *client.leader_window.lock().unwrap() = LeaderWindow::Ahead;
    wait_for("the takeover", SOON, || {
        client.bam_state() == BamConnectionState::Connected
    })
    .await;
}

/// A builder that sends a slot's batch in time keeps the slot: before its leader state (held
/// for the slot), or within 40 ms of it.
#[tokio::test(flavor = "multi_thread")]
async fn test_builder_that_sends_in_time_keeps_its_slots() {
    let (builder, client, _) = one_builder().await;
    builder.send(Resp::MultipleAtomicTxnBatch(MultipleAtomicTxnBatch {
        batches: vec![batch(1, 104)],
    }));
    tokio::time::sleep(Duration::from_millis(50)).await;
    *client.leader_bank.lock().unwrap() = Some(104);
    *client.leader_state.lock().unwrap() = Some(leader_state(104, Duration::from_millis(400)));
    client.batches.recv_timeout(SOON).unwrap();
    tokio::time::sleep(Duration::from_millis(150)).await;
    assert_eq!(client.bam_state(), BamConnectionState::Connected);

    *client.leader_bank.lock().unwrap() = Some(105);
    *client.leader_state.lock().unwrap() = Some(leader_state(105, Duration::from_millis(400)));
    wait_for("the leader state", SOON, || {
        builder.leader_states().len() == 2
    })
    .await;
    serve(&client, &builder, 2, 105);
    tokio::time::sleep(Duration::from_millis(150)).await;
    assert_eq!(client.bam_state(), BamConnectionState::Connected);
    assert!(builder.results().is_empty());
}
