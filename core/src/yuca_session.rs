//! One connection to a Yuca builder: the TCP connect, `GetAuthChallenge`, the proof signed by
//! the validator identity, `InitSchedulerStream` opened with it, and, once the builder's first
//! `BuilderHeartBeat` says it took the proof, a `ValidatorHeartBeat` every 5 s, a `Pong` for each
//! `Ping`, `GetBuilderConfig` every 5 s and the `ForwardBundles` streams, each opened again 1 s
//! after it ends.
//!
//! The connection ends, with the reason, when it breaks, a unary call goes 5 s unanswered, the
//! scheduler stream ends, or no `BuilderHeartBeat` comes for 6 s (from the connect on, so the
//! connect, the handshake and the proof get 6 s too). What the session does next, and everything
//! the connection reports, belongs to the manager (`yuca_manager`).
//!
//! The round trip is measured on `GetBuilderConfig`: tonic gives no HTTP/2 PING, and the
//! protocol's `Ping` is the builder's own measure. The gRPC byte counts are the protobuf messages,
//! not the HTTP/2 frames.

use {
    crate::{
        yuca_config::{MAX_YUCA_BUNDLE_STREAMS, YucaBuilder},
        yuca_convert::{CAPABILITIES, auth_proof},
    },
    futures::{StreamExt, future::OptionFuture},
    jito_protos::proto::{
        yuca_api::{
            AuthChallengeRequest, ConfigRequest, ConfigResponse, ForwardBundlesMessage,
            SchedulerMessage, SchedulerMessageV0, SchedulerResponse, SchedulerResponseV0,
            forward_bundles_message, scheduler_message::VersionedMsg as MessageVersion,
            scheduler_message_v0::Msg, scheduler_response::VersionedMsg as ResponseVersion,
            scheduler_response_v0::Resp, yuca_api_client::YucaApiClient,
        },
        yuca_types::{AuthProof, MultipleAtomicTxnBatch, Pong, ValidatorHeartBeat, YucaConfig},
    },
    prost::Message,
    solana_gossip::cluster_info::ClusterInfo,
    solana_keypair::Keypair,
    solana_signer::Signer,
    std::{
        error::Error,
        future::Future,
        pin::Pin,
        sync::{
            Arc,
            atomic::{
                AtomicBool, AtomicU64,
                Ordering::{Acquire, Relaxed, Release},
            },
        },
        time::{Duration, Instant, SystemTime},
    },
    tokio::{
        runtime::Handle,
        sync::mpsc,
        task::{JoinHandle, JoinSet},
        time::{self, MissedTickBehavior, error::Elapsed},
    },
    tokio_stream::wrappers::ReceiverStream,
    tonic::{Response, Status, transport::Channel},
};

pub const HEARTBEAT_INTERVAL: Duration = Duration::from_secs(5);
pub const CONFIG_INTERVAL: Duration = Duration::from_secs(5);
/// A unary call's answer, at most.
pub const REQUEST_TIMEOUT: Duration = Duration::from_secs(5);
/// No `BuilderHeartBeat` for this long ends the connection.
pub const SILENCE: Duration = Duration::from_secs(6);
/// A `ForwardBundles` stream that ended opens again this long after.
pub const BUNDLE_STREAM_REOPEN: Duration = Duration::from_secs(1);
/// Messages waiting for the scheduler stream: heartbeats, pongs, leader states, results.
const SCHEDULER_STREAM_CAPACITY: usize = 1024;
/// The proof and one bundle: a stream with no room for a bundle now is skipped.
const BUNDLE_STREAM_CAPACITY: usize = 2;
/// Events waiting for the manager; a full queue holds up the builder's stream.
pub const EVENT_CAPACITY: usize = 4096;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DisconnectReason {
    /// The TCP connect, or the HTTP/2 handshake, failed.
    ConnectFail,
    /// The connection broke.
    Io,
    /// No `BuilderHeartBeat` for [`SILENCE`].
    Silence,
    /// A unary call got no answer in [`REQUEST_TIMEOUT`].
    Timeout,
    /// The challenge or the proof was refused.
    AuthFail,
    /// The builder ended the live session.
    StreamEnd,
    /// The validator identity switched.
    Keyswitch,
    /// The admin RPC disabled the client or moved the builder.
    Control,
    /// The connection's task ended without saying why: it panicked.
    Gone,
    /// The client dropped a result with the scheduler stream up but full: the builder would
    /// never learn the batch's outcome, so the session ends and the builder stops building.
    ResultDropped,
}

impl DisconnectReason {
    pub const ALL: [Self; 10] = [
        Self::ConnectFail,
        Self::Io,
        Self::Silence,
        Self::Timeout,
        Self::AuthFail,
        Self::StreamEnd,
        Self::Keyswitch,
        Self::Control,
        Self::Gone,
        Self::ResultDropped,
    ];

    pub fn name(self) -> &'static str {
        match self {
            Self::ConnectFail => "connect_fail",
            Self::Io => "io",
            Self::Silence => "silence",
            Self::Timeout => "timeout",
            Self::AuthFail => "auth_fail",
            Self::StreamEnd => "stream_end",
            Self::Keyswitch => "keyswitch",
            Self::Control => "control",
            Self::Gone => "gone",
            Self::ResultDropped => "result_dropped",
        }
    }

    /// A switch of identity or a command is no failure: the session reconnects at once.
    pub fn backs_off(self) -> bool {
        !matches!(self, Self::Keyswitch | Self::Control)
    }
}

pub enum ConnectionEvent {
    /// Connected; the challenge is asked.
    Authenticating,
    /// The builder's first heartbeat: the proof was taken. `stream` takes the scheduler messages.
    Live {
        heart_beat: HeartBeat,
        stream: mpsc::Sender<SchedulerMessage>,
    },
    HeartBeat(HeartBeat),
    /// With the round trip of the call that brought it.
    Config(YucaConfig, Duration),
    /// With the instant the message arrived.
    Batches(MultipleAtomicTxnBatch, Instant),
    /// `ForwardBundles` stream `index` (re)opened: the sender takes its bundles until it closes.
    BundleStream(usize, mpsc::Sender<ForwardBundlesMessage>),
    Closed(DisconnectReason),
}

#[derive(Clone, Copy, Debug)]
pub struct HeartBeat {
    pub standby: bool,
    /// What the builder takes on this session, of what the proof offered.
    pub capabilities: u64,
    /// From the builder's `time_sent_microseconds` to its arrival, by the two wall clocks: their
    /// offset included, 0 if negative.
    pub delay_us: u64,
    pub arrival: Instant,
}

pub struct Event {
    pub session: usize,
    pub connection: u64,
    pub event: ConnectionEvent,
}

/// Counted by the connections of one session, reported and reset by the manager.
#[derive(Default)]
pub struct ConnectionCounters {
    pub heartbeat_rx: AtomicU64,
    pub heartbeat_tx_ok: AtomicU64,
    pub heartbeat_tx_fail: AtomicU64,
    pub pong_tx_ok: AtomicU64,
    pub pong_tx_fail: AtomicU64,
    pub config_ok: AtomicU64,
    pub config_fail: AtomicU64,
    /// Scheduler responses that carry no message this client knows.
    pub malformed: AtomicU64,
    /// Protobuf bytes of the messages written to the builder, and read from it.
    pub grpc_tx_bytes: AtomicU64,
    pub grpc_rx_bytes: AtomicU64,
    /// gRPC calls opened, streams included.
    pub grpc_request: AtomicU64,
    /// By `ForwardBundles` stream.
    pub bundle_stream_opened: [AtomicU64; MAX_YUCA_BUNDLE_STREAMS],
    pub bundle_stream_ended: [AtomicU64; MAX_YUCA_BUNDLE_STREAMS],
}

/// A running connection; dropping it closes it.
pub struct Connection {
    pub id: u64,
    task: JoinHandle<()>,
    /// Set once the task has sent its `Closed`, its last act.
    closed: Arc<AtomicBool>,
}

impl Drop for Connection {
    fn drop(&mut self) {
        self.task.abort();
    }
}

impl Connection {
    #[allow(clippy::too_many_arguments)]
    pub fn spawn(
        runtime: &Handle,
        session: usize,
        id: u64,
        builder: &YucaBuilder,
        bundle_streams: usize,
        identity: Arc<Keypair>,
        cluster_info: Arc<ClusterInfo>,
        events: mpsc::Sender<Event>,
        counters: Arc<ConnectionCounters>,
    ) -> Self {
        let builder = builder.clone();
        let closed = Arc::new(AtomicBool::new(false));
        let task_closed = closed.clone();
        let task = runtime.spawn(async move {
            let emit = Emitter {
                session,
                connection: id,
                events,
            };
            let reason = run(
                &builder,
                bundle_streams,
                &identity,
                &cluster_info,
                &emit,
                counters,
            )
            .await;
            emit.send(ConnectionEvent::Closed(reason)).await;
            // The last act: a task finished without it never said why it closed.
            task_closed.store(true, Release);
        });
        Self { id, task, closed }
    }

    /// Whether the task ended without its `Closed`: a panic, which would leave the session as it
    /// was for good.
    pub fn gone(&self) -> bool {
        self.task.is_finished() && !self.closed.load(Acquire)
    }
}

struct Emitter {
    session: usize,
    connection: u64,
    events: mpsc::Sender<Event>,
}

impl Emitter {
    /// A manager gone is a validator exiting: what it misses does not matter.
    async fn send(&self, event: ConnectionEvent) {
        let _ = self
            .events
            .send(Event {
                session: self.session,
                connection: self.connection,
                event,
            })
            .await;
    }
}

/// `call` within [`REQUEST_TIMEOUT`] and before `silence`.
async fn call<T>(
    call: impl Future<Output = Result<Response<T>, Status>>,
    silence: time::Instant,
) -> Result<Result<T, Status>, DisconnectReason> {
    tokio::select! {
        result = call => Ok(result.map(Response::into_inner)),
        () = time::sleep(REQUEST_TIMEOUT) => Err(DisconnectReason::Timeout),
        () = time::sleep_until(silence) => Err(DisconnectReason::Silence),
    }
}

/// A status tonic made from a transport error carries its source; one the builder sent does not.
fn broke(status: &Status) -> bool {
    status.source().is_some()
}

fn scheduler_message(msg: Msg) -> SchedulerMessage {
    SchedulerMessage {
        versioned_msg: Some(MessageVersion::V0(SchedulerMessageV0 { msg: Some(msg) })),
    }
}

fn now_us() -> u64 {
    SystemTime::now()
        .duration_since(SystemTime::UNIX_EPOCH)
        .map_or(0, |since| {
            u64::try_from(since.as_micros()).unwrap_or(u64::MAX)
        })
}

/// The messages of `outbound` as tonic takes them to write, their bytes counted.
fn counted<T: Message + 'static>(
    outbound: mpsc::Receiver<T>,
    counters: Arc<ConnectionCounters>,
) -> impl futures::Stream<Item = T> + Send + 'static {
    ReceiverStream::new(outbound).inspect(move |message| {
        counters
            .grpc_tx_bytes
            .fetch_add(message.encoded_len() as u64, Relaxed);
    })
}

type ConfigCall =
    Pin<Box<dyn Future<Output = Result<Result<Response<ConfigResponse>, Status>, Elapsed>> + Send>>;

/// `identity` signs the proof, unless the validator's in `cluster_info` is another by then.
async fn run(
    builder: &YucaBuilder,
    bundle_streams: usize,
    identity: &Keypair,
    cluster_info: &ClusterInfo,
    emit: &Emitter,
    counters: Arc<ConnectionCounters>,
) -> DisconnectReason {
    let url = &builder.url;
    let mut silence = time::Instant::now() + SILENCE;
    // The address resolved when the builder was set, with `host:port` as the authority.
    let (Ok(endpoint), Ok(origin)) = (
        Channel::from_shared(format!("http://{}", builder.addr)),
        format!("http://{url}").parse(),
    ) else {
        // The admin RPC and the CLI only take host:port.
        return DisconnectReason::ConnectFail;
    };
    let endpoint = endpoint.origin(origin).tcp_nodelay(true);
    let channel = tokio::select! {
        channel = endpoint.connect() => match channel {
            Ok(channel) => channel,
            Err(err) => {
                info!("yuca: connect to {url} failed: {err}");
                return DisconnectReason::ConnectFail;
            }
        },
        () = time::sleep_until(silence) => return DisconnectReason::Silence,
    };
    let mut client = YucaApiClient::new(channel);
    emit.send(ConnectionEvent::Authenticating).await;
    counters.grpc_request.fetch_add(1, Relaxed);

    // One challenge per attempt: the builder spends it on the first proof that names it.
    let challenge = match call(client.get_auth_challenge(AuthChallengeRequest {}), silence).await {
        Ok(Ok(challenge)) => {
            counters
                .grpc_rx_bytes
                .fetch_add(challenge.encoded_len() as u64, Relaxed);
            challenge.challenge_to_sign
        }
        Ok(Err(status)) => {
            warn!("yuca: GetAuthChallenge to {url} failed: {status}");
            return if broke(&status) {
                DisconnectReason::Io
            } else {
                DisconnectReason::AuthFail
            };
        }
        Err(reason) => return reason,
    };
    // Switched since the connect: the manager redoes the session with the new one.
    if cluster_info.id() != identity.pubkey() {
        info!("yuca: identity switched before the proof to {url}");
        return DisconnectReason::Keyswitch;
    }
    let Some(proof) = auth_proof(challenge, identity) else {
        warn!("yuca: {url} sent a challenge that is not 46 bytes");
        return DisconnectReason::AuthFail;
    };

    let (stream, outbound) = mpsc::channel(SCHEDULER_STREAM_CAPACITY);
    // The channel is new: the proof goes first.
    let _ = stream.try_send(scheduler_message(Msg::AuthProof(proof.clone())));
    counters.grpc_request.fetch_add(1, Relaxed);
    let mut inbound = match call(
        client.init_scheduler_stream(counted(outbound, counters.clone())),
        silence,
    )
    .await
    {
        Ok(Ok(inbound)) => inbound,
        Ok(Err(status)) => {
            warn!("yuca: {url} refused the scheduler stream: {status}");
            return if broke(&status) {
                DisconnectReason::Io
            } else {
                DisconnectReason::AuthFail
            };
        }
        Err(reason) => return reason,
    };

    let mut live = false;
    let mut heartbeat = time::interval(HEARTBEAT_INTERVAL);
    heartbeat.set_missed_tick_behavior(MissedTickBehavior::Delay);
    let mut config_tick = time::interval(CONFIG_INTERVAL);
    config_tick.set_missed_tick_behavior(MissedTickBehavior::Delay);
    let mut config_call: Option<(ConfigCall, Instant)> = None;
    // Dropped with the connection, which ends the streams.
    let mut bundle_stream_tasks = JoinSet::new();

    loop {
        tokio::select! {
            biased;
            message = inbound.message() => {
                let message = match message {
                    Ok(Some(message)) => message,
                    Ok(None) => {
                        warn!("yuca: {url} ended the scheduler stream");
                        return if live { DisconnectReason::StreamEnd } else { DisconnectReason::AuthFail };
                    }
                    Err(status) => {
                        warn!("yuca: scheduler stream with {url} ended: {status}");
                        return if broke(&status) {
                            DisconnectReason::Io
                        } else if live {
                            DisconnectReason::StreamEnd
                        } else {
                            DisconnectReason::AuthFail
                        };
                    }
                };
                counters.grpc_rx_bytes.fetch_add(message.encoded_len() as u64, Relaxed);
                let SchedulerResponse {
                    versioned_msg: Some(ResponseVersion::V0(SchedulerResponseV0 { resp: Some(resp) })),
                } = message
                else {
                    counters.malformed.fetch_add(1, Relaxed);
                    continue;
                };
                match resp {
                    Resp::HeartBeat(heart_beat) => {
                        let standby = heart_beat.standby;
                        silence = time::Instant::now() + SILENCE;
                        counters.heartbeat_rx.fetch_add(1, Relaxed);
                        let heart_beat = HeartBeat {
                            standby,
                            // Only what the proof offered: a bit nobody offered means nothing.
                            capabilities: heart_beat.capabilities & CAPABILITIES,
                            delay_us: now_us().saturating_sub(heart_beat.time_sent_microseconds),
                            arrival: Instant::now(),
                        };
                        if live {
                            emit.send(ConnectionEvent::HeartBeat(heart_beat)).await;
                        } else {
                            live = true;
                            info!(
                                "yuca: session with {url} live, {}",
                                if standby { "standby" } else { "active" }
                            );
                            emit.send(ConnectionEvent::Live { heart_beat, stream: stream.clone() })
                                .await;
                            for index in 0..bundle_streams {
                                bundle_stream_tasks.spawn(bundle_stream(
                                    index,
                                    client.clone(),
                                    proof.clone(),
                                    Emitter {
                                        session: emit.session,
                                        connection: emit.connection,
                                        events: emit.events.clone(),
                                    },
                                    counters.clone(),
                                ));
                            }
                        }
                    }
                    Resp::Ping(ping) => {
                        let pong = scheduler_message(Msg::Pong(Pong { id: ping.id }));
                        let counter = if stream.try_send(pong).is_ok() {
                            &counters.pong_tx_ok
                        } else {
                            &counters.pong_tx_fail
                        };
                        counter.fetch_add(1, Relaxed);
                    }
                    Resp::MultipleAtomicTxnBatch(batches) => {
                        emit.send(ConnectionEvent::Batches(batches, Instant::now())).await;
                    }
                }
            }
            () = time::sleep_until(silence) => {
                warn!("yuca: no BuilderHeartBeat from {url} for {SILENCE:?}");
                return DisconnectReason::Silence;
            }
            Some(result) = OptionFuture::from(config_call.as_mut().map(|(call, _)| call)), if config_call.is_some() => {
                let rtt = config_call.take().map_or(Duration::ZERO, |(_, sent)| sent.elapsed());
                match result {
                    Err(_) => {
                        warn!("yuca: GetBuilderConfig to {url} got no answer in {REQUEST_TIMEOUT:?}");
                        return DisconnectReason::Timeout;
                    }
                    Ok(Ok(response)) => {
                        let response = response.into_inner();
                        counters.grpc_rx_bytes.fetch_add(response.encoded_len() as u64, Relaxed);
                        match response.yuca_config {
                            Some(config) => {
                                counters.config_ok.fetch_add(1, Relaxed);
                                emit.send(ConnectionEvent::Config(config, rtt)).await;
                            }
                            None => {
                                warn!("yuca: {url} answered GetBuilderConfig with no config");
                                counters.config_fail.fetch_add(1, Relaxed);
                            }
                        }
                    }
                    Ok(Err(status)) => {
                        warn!("yuca: GetBuilderConfig to {url} failed: {status}");
                        counters.config_fail.fetch_add(1, Relaxed);
                        if broke(&status) {
                            return DisconnectReason::Io;
                        }
                    }
                }
            }
            _ = heartbeat.tick(), if live => {
                let heart_beat = scheduler_message(Msg::HeartBeat(ValidatorHeartBeat {
                    time_sent_microseconds: now_us(),
                }));
                let counter = if stream.try_send(heart_beat).is_ok() {
                    &counters.heartbeat_tx_ok
                } else {
                    &counters.heartbeat_tx_fail
                };
                counter.fetch_add(1, Relaxed);
            }
            _ = config_tick.tick(), if live && config_call.is_none() => {
                let mut client = client.clone();
                counters.grpc_request.fetch_add(1, Relaxed);
                config_call = Some((Box::pin(async move {
                    time::timeout(REQUEST_TIMEOUT, client.get_builder_config(ConfigRequest {})).await
                }), Instant::now()));
            }
        }
    }
}

/// `ForwardBundles` stream `index` of a live session: opened with the session's proof, opened
/// again [`BUNDLE_STREAM_REOPEN`] after it ends, the session going on.
async fn bundle_stream(
    index: usize,
    mut client: YucaApiClient<Channel>,
    proof: AuthProof,
    emit: Emitter,
    counters: Arc<ConnectionCounters>,
) {
    let session = emit.session;
    loop {
        let (stream, outbound) = mpsc::channel(BUNDLE_STREAM_CAPACITY);
        // The channel is new: the proof goes first.
        let _ = stream.try_send(ForwardBundlesMessage {
            msg: Some(forward_bundles_message::Msg::AuthProof(proof.clone())),
        });
        emit.send(ConnectionEvent::BundleStream(index, stream))
            .await;
        counters.bundle_stream_opened[index].fetch_add(1, Relaxed);
        counters.grpc_request.fetch_add(1, Relaxed);
        match client
            .forward_bundles(counted(outbound, counters.clone()))
            .await
        {
            Ok(ack) => info!(
                "yuca: builder {session} ended its bundle stream {index} after {} bundles",
                ack.into_inner().bundles_received
            ),
            Err(status) => {
                warn!("yuca: bundle stream {index} of builder {session} ended: {status}")
            }
        }
        counters.bundle_stream_ended[index].fetch_add(1, Relaxed);
        time::sleep(BUNDLE_STREAM_REOPEN).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    async fn finished(connection: &Connection) {
        while !connection.task.is_finished() {
            time::sleep(Duration::from_millis(1)).await;
        }
    }

    #[tokio::test]
    async fn a_task_that_panicked_is_gone() {
        let connection = Connection {
            id: 1,
            task: tokio::spawn(async { panic!("the connection task panics") }),
            closed: Arc::default(),
        };
        finished(&connection).await;
        assert!(connection.gone());

        let closed = Arc::new(AtomicBool::new(false));
        let task_closed = closed.clone();
        let connection = Connection {
            id: 2,
            task: tokio::spawn(async move { task_closed.store(true, Release) }),
            closed,
        };
        finished(&connection).await;
        assert!(!connection.gone());
    }
}
