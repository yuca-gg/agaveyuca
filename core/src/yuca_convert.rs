//! The edge between the YucaApi wire types and the BAM types the scheduler path
//! (`bam_receive_and_buffer`, `bam_scheduler`) consumes and produces.
//!
//! The batch and result messages carry the same field numbers in both protocols, so these
//! conversions move fields one to one. Each one destructures its source in full and builds its
//! target in full: a field added to either side fails the build here instead of being dropped.

use {
    crate::{
        banking_stage::transaction_scheduler::bam_scheduler::MAX_PACKETS_PER_BUNDLE,
        proxy::block_engine_stage::BlockBuilderFeeInfo, yuca_leader_state::YucaLeaderState,
    },
    agave_transaction_view::transaction_view::SanitizedTransactionView,
    jito_protos::proto::{
        bam_types,
        yuca_types::{self, AuthProof, Socket, YucaConfig},
    },
    solana_message::v1::{MAX_TRANSACTION_SIZE, V1_PREFIX},
    solana_packet::PACKET_DATA_SIZE,
    solana_perf::packet::PacketBatch,
    solana_signer::Signer,
    solana_turbine::{MAX_SHRED_RECEIVER_ADDRESSES, ShredReceiverAddresses},
    std::{
        net::{IpAddr, Ipv4Addr, SocketAddr},
        time::Instant,
    },
};

/// The label a Yuca auth payload starts with, NUL included.
pub const AUTH_LABEL: &[u8; 20] = b"X_OFF_CHAIN_YUCA_V1\0";
/// The builder's challenge: "challenge-" and a UUID v4.
pub const AUTH_CHALLENGE_LEN: usize = 46;
pub const AUTH_PAYLOAD_LEN: usize = AUTH_LABEL.len() + AUTH_CHALLENGE_LEN;
const _: () = assert!(AUTH_PAYLOAD_LEN == 66);

/// `AuthProof::capabilities` and `BuilderHeartBeat::capabilities`: the client can send, and the
/// builder takes, `ForwardedTransactions` on the session's `ForwardBundles` streams.
pub const CAP_FORWARD_TXNS: u64 = 1 << 0;
/// A `ClientSlotReport` on the scheduler stream.
pub const CAP_SLOT_REPORT: u64 = 1 << 1;
/// What this client can send.
pub const CAPABILITIES: u64 = CAP_FORWARD_TXNS | CAP_SLOT_REPORT;
/// Transactions in one `ForwardedTransactions`, at most.
pub const MAX_FORWARDED_TXNS_PER_MESSAGE: usize = 32;

/// The gossip TPU is the builder's port + 6 (`FetchStageManager`), so a TPU port tops out 6 below
/// `u16::MAX`.
const TPU_PORT_MAX: u16 = u16::MAX - 6;

/// The bytes the validator signs to answer `challenge`: the label, then the challenge. `None`
/// unless the challenge is exactly [`AUTH_CHALLENGE_LEN`] bytes; the session then fails auth.
pub fn auth_payload(challenge: &str) -> Option<[u8; AUTH_PAYLOAD_LEN]> {
    let challenge: &[u8; AUTH_CHALLENGE_LEN] = challenge.as_bytes().try_into().ok()?;
    let mut payload = [0; AUTH_PAYLOAD_LEN];
    let (label, rest) = payload.split_at_mut(AUTH_LABEL.len());
    label.copy_from_slice(AUTH_LABEL);
    rest.copy_from_slice(challenge);
    Some(payload)
}

/// The `AuthProof` for `challenge_to_sign`, signed by the validator identity `signer`, with the
/// pubkey and the signature in base58. `None` if the challenge is malformed or signing fails.
pub fn auth_proof(challenge_to_sign: String, signer: &(impl Signer + ?Sized)) -> Option<AuthProof> {
    let payload = auth_payload(&challenge_to_sign)?;
    let signature = signer.try_sign_message(&payload).ok()?;
    Some(AuthProof {
        challenge_to_sign,
        validator_pubkey: signer.try_pubkey().ok()?.to_string(),
        signature: signature.to_string(),
        // The client keeps a batch for a slot whose bank is not open yet, and hands it to the
        // BAM path, which runs a batch in any slot up to its `max_schedule_slot`, only then.
        holds_later_slot_batches: true,
        capabilities: CAPABILITIES,
    })
}

/// The builder's batches as the BAM receive path takes them. `seq_id` gives each batch the id it
/// carries through the scheduler; its result comes back with that id.
pub fn batches_to_bam(
    batches: yuca_types::MultipleAtomicTxnBatch,
    mut seq_id: impl FnMut(&yuca_types::AtomicTxnBatch) -> u32,
) -> bam_types::MultipleAtomicTxnBatch {
    let yuca_types::MultipleAtomicTxnBatch { batches } = batches;
    bam_types::MultipleAtomicTxnBatch {
        batches: batches
            .into_iter()
            .map(|batch| {
                let seq_id = seq_id(&batch);
                batch_to_bam(batch, seq_id)
            })
            .collect(),
        mss_padding: bytes::Bytes::new(),
    }
}

fn batch_to_bam(batch: yuca_types::AtomicTxnBatch, seq_id: u32) -> bam_types::AtomicTxnBatch {
    let yuca_types::AtomicTxnBatch {
        seq_id: _,
        max_schedule_slot,
        packets,
    } = batch;
    bam_types::AtomicTxnBatch {
        seq_id,
        max_schedule_slot,
        packets: packets.into_iter().map(packet_to_bam).collect(),
    }
}

fn packet_to_bam(packet: yuca_types::Packet) -> bam_types::Packet {
    let yuca_types::Packet { data, meta } = packet;
    bam_types::Packet {
        data,
        meta: meta.map(|yuca_types::Meta { size, flags }| bam_types::Meta {
            size,
            flags: flags.map(
                |yuca_types::PacketFlags {
                     simple_vote_tx,
                     revert_on_error,
                 }| bam_types::PacketFlags {
                    simple_vote_tx,
                    revert_on_error,
                },
            ),
        }),
    }
}

/// A BAM batch result as the builder takes it, under the builder's `seq_id` for the batch.
/// `leader_residence_us` is the time from the batch's arrival to the result going out, 0 if not
/// known yet. The waits (`leader_queue_us` and its parts) are the caller's to set.
pub fn result_to_yuca(
    result: bam_types::AtomicTxnBatchResult,
    seq_id: u32,
    leader_residence_us: u32,
) -> yuca_types::AtomicTxnBatchResult {
    use {
        bam_types::atomic_txn_batch_result::Result as BamResult,
        yuca_types::atomic_txn_batch_result::Result as YucaResult,
    };
    let bam_types::AtomicTxnBatchResult { seq_id: _, result } = result;
    yuca_types::AtomicTxnBatchResult {
        seq_id,
        result: result.map(|result| match result {
            BamResult::Committed(committed) => YucaResult::Committed(committed_to_yuca(committed)),
            BamResult::NotCommitted(not_committed) => {
                YucaResult::NotCommitted(not_committed_to_yuca(not_committed))
            }
        }),
        leader_residence_us,
        leader_queue_us: 0,
        leader_not_ready_us: 0,
        leader_head_us: 0,
    }
}

fn committed_to_yuca(committed: bam_types::Committed) -> yuca_types::Committed {
    let bam_types::Committed {
        transaction_results,
    } = committed;
    yuca_types::Committed {
        transaction_results: transaction_results
            .into_iter()
            .map(
                |bam_types::TransactionCommittedResult {
                     cus_consumed,
                     feepayer_balance_lamports,
                     loaded_accounts_data_size,
                     execution_success,
                 }| yuca_types::TransactionCommittedResult {
                    cus_consumed,
                    feepayer_balance_lamports,
                    loaded_accounts_data_size,
                    execution_success,
                },
            )
            .collect(),
    }
}

/// The enums (`TransactionErrorReason`, `SchedulingError`, `DeserializationErrorReason`) number
/// their values the same in both protocols, so their `i32`s pass through.
fn not_committed_to_yuca(not_committed: bam_types::NotCommitted) -> yuca_types::NotCommitted {
    use {
        bam_types::not_committed::Reason as BamReason,
        yuca_types::not_committed::Reason as YucaReason,
    };
    let bam_types::NotCommitted { reason } = not_committed;
    yuca_types::NotCommitted {
        reason: reason.map(|reason| match reason {
            BamReason::TransactionError(bam_types::TransactionError { index, reason }) => {
                YucaReason::TransactionError(yuca_types::TransactionError { index, reason })
            }
            BamReason::SchedulingError(error) => YucaReason::SchedulingError(error),
            BamReason::GenericInvalid(bam_types::GenericInvalid { message }) => {
                YucaReason::GenericInvalid(yuca_types::GenericInvalid { message })
            }
            BamReason::DeserializationError(bam_types::DeserializationError { index, reason }) => {
                YucaReason::DeserializationError(yuca_types::DeserializationError { index, reason })
            }
        }),
    }
}

/// `state` as the `LeaderState` sent at `now`. `None` once its slot ended more than
/// [`LEADER_STATE_GRACE`](crate::yuca_leader_state::LEADER_STATE_GRACE) before `now`: drop it.
/// The parent goes out only once its block id is known: the builder takes the two together.
pub fn leader_state_to_yuca(
    state: &YucaLeaderState,
    now: Instant,
) -> Option<yuca_types::LeaderState> {
    let YucaLeaderState {
        slot,
        tick,
        slot_cu_budget_remaining,
        parent,
        slot_end: _,
    } = *state;
    Some(yuca_types::LeaderState {
        slot,
        tick,
        slot_cu_budget_remaining,
        parent_slot: parent.map(|(slot, _)| slot),
        parent_block_id: parent.map(|(_, block_id)| block_id.as_bytes().to_vec()),
        atomic_batches_enabled: None,
        slot_remaining_ns: Some(state.slot_remaining_ns(now)?),
    })
}

/// Why [`forwarded_bundle`] refused a Block Engine bundle.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BundleDrop {
    /// No packet, or over [`MAX_PACKETS_PER_BUNDLE`].
    PacketCount,
    /// A packet the Block Engine stage discarded (`proto_packet_to_packet`), or an empty one.
    Discarded,
    /// A packet over what the BAM path takes back (`bam_receive_and_buffer`):
    /// [`MAX_TRANSACTION_SIZE`] for a v1 transaction, [`PACKET_DATA_SIZE`] for any other.
    Oversized,
}

/// A Block Engine bundle as the builder takes it on `ForwardBundles`: every packet atomic, none a
/// vote, tagged with the block builder and commission the Block Engine last reported. Its ages
/// (`be_rx_delay_us`, `hold_us`) are the caller's to set.
///
/// The tee sits before the bundle sigverify stage, so `enable_tx_v1` is not checked here: the
/// builder refuses a v1 transaction while the feature is off, and so does the BAM path when
/// the batch comes back.
pub fn forwarded_bundle(
    batch: &PacketBatch,
    bundle_id: u64,
    fee_info: &BlockBuilderFeeInfo,
) -> Result<yuca_types::ForwardedBundle, BundleDrop> {
    if batch.is_empty() || batch.len() > MAX_PACKETS_PER_BUNDLE {
        return Err(BundleDrop::PacketCount);
    }
    let packets = batch
        .iter()
        .map(|packet| {
            let data = packet
                .data(..)
                .filter(|data| !data.is_empty())
                .ok_or(BundleDrop::Discarded)?;
            let max_size = if data.first() == Some(&V1_PREFIX) {
                MAX_TRANSACTION_SIZE
            } else {
                PACKET_DATA_SIZE
            };
            if data.len() > max_size {
                return Err(BundleDrop::Oversized);
            }
            Ok(yuca_types::Packet {
                data: bytes::Bytes::copy_from_slice(data),
                meta: Some(yuca_types::Meta {
                    size: data.len() as u64,
                    flags: Some(yuca_types::PacketFlags {
                        simple_vote_tx: false,
                        revert_on_error: true,
                    }),
                }),
            })
        })
        .collect::<Result<Vec<_>, _>>()?;
    Ok(yuca_types::ForwardedBundle {
        packets,
        bundle_id,
        // The Block Engine stage stores at most 100.
        commission: u32::try_from(fee_info.block_builder_commission).unwrap_or(u32::MAX),
        commission_pubkey: fee_info.block_builder.to_string(),
        be_rx_delay_us: 0,
        hold_us: 0,
    })
}

/// The first signature of the serialized transaction `data`. `None` if `data` is no transaction.
pub fn first_signature(data: &[u8]) -> Option<[u8; 64]> {
    let view = SanitizedTransactionView::try_new_sanitized(data).ok()?;
    view.signatures().first().copied().map(Into::into)
}

/// The builder's TPU and TPU forwards, as `BamDependencies::bam_tpu_info` holds them. `None` if
/// either is missing or invalid.
pub fn tpu_addrs(config: &YucaConfig) -> Option<(SocketAddr, SocketAddr)> {
    let tpu = sockaddr(config.tpu_sock.as_ref()?, TPU_PORT_MAX)?;
    let tpu_fwd = sockaddr(config.tpu_fwd_sock.as_ref()?, TPU_PORT_MAX)?;
    Some((tpu, tpu_fwd))
}

/// The builder's shred receivers: the valid ones, without duplicates, at most
/// [`MAX_SHRED_RECEIVER_ADDRESSES`]. Fewer than `config.shred_socks` means some were dropped.
pub fn shred_addrs(config: &YucaConfig) -> ShredReceiverAddresses {
    let mut addrs = ShredReceiverAddresses::new();
    for addr in config
        .shred_socks
        .iter()
        .filter_map(|socket| sockaddr(socket, u16::MAX))
    {
        if addrs.len() == MAX_SHRED_RECEIVER_ADDRESSES {
            break;
        }
        if !addrs.contains(&addr) {
            addrs.push(addr);
        }
    }
    addrs
}

/// A unicast IPv4 address other than 0.0.0.0, on a port in `1..=port_max`.
fn sockaddr(Socket { ip, port }: &Socket, port_max: u16) -> Option<SocketAddr> {
    let ip: Ipv4Addr = ip.parse().ok()?;
    let port = u16::try_from(*port)
        .ok()
        .filter(|port| (1..=port_max).contains(port))?;
    (!ip.is_unspecified() && !ip.is_multicast() && !ip.is_broadcast())
        .then_some(SocketAddr::new(IpAddr::V4(ip), port))
}

#[cfg(test)]
mod tests {
    use {
        super::*,
        jito_protos::proto::{
            bam_types::{
                DeserializationErrorReason, SchedulingError, TransactionErrorReason,
                atomic_txn_batch_result, not_committed::Reason,
            },
            yuca_types::{
                DeserializationErrorReason as YucaDeserializationErrorReason,
                SchedulingError as YucaSchedulingError,
                TransactionErrorReason as YucaTransactionErrorReason,
            },
        },
        prost::Message,
        solana_keypair::Keypair,
        solana_signature::Signature,
    };

    const CHALLENGE: &str = "challenge-0b6b8d3e-6a4c-4f0e-9c1d-2f5a7b9e1c3d";

    fn yuca_packet(data: &[u8], flags: Option<(bool, bool)>) -> yuca_types::Packet {
        yuca_types::Packet {
            data: data.to_vec().into(),
            meta: Some(yuca_types::Meta {
                size: data.len() as u64,
                flags: flags.map(
                    |(simple_vote_tx, revert_on_error)| yuca_types::PacketFlags {
                        simple_vote_tx,
                        revert_on_error,
                    },
                ),
            }),
        }
    }

    fn yuca_batches() -> yuca_types::MultipleAtomicTxnBatch {
        yuca_types::MultipleAtomicTxnBatch {
            batches: vec![
                yuca_types::AtomicTxnBatch {
                    seq_id: 7,
                    max_schedule_slot: 312_000_124,
                    packets: vec![
                        yuca_packet(&[1, 2, 3], Some((false, true))),
                        yuca_packet(&[4, 5], Some((false, true))),
                    ],
                },
                yuca_types::AtomicTxnBatch {
                    seq_id: 7,
                    max_schedule_slot: 312_000_125,
                    packets: vec![yuca_packet(&[6], Some((true, false)))],
                },
                yuca_types::AtomicTxnBatch {
                    seq_id: 9,
                    max_schedule_slot: 312_000_125,
                    packets: vec![
                        yuca_types::Packet {
                            data: vec![7].into(),
                            meta: None,
                        },
                        yuca_packet(&[8], None),
                    ],
                },
            ],
        }
    }

    #[test]
    fn test_auth_payload() {
        assert_eq!(CHALLENGE.len(), AUTH_CHALLENGE_LEN);
        let payload = auth_payload(CHALLENGE).unwrap();
        assert_eq!(payload.len(), 66);
        assert_eq!(&payload[..20], b"X_OFF_CHAIN_YUCA_V1\0");
        assert_eq!(&payload[20..], CHALLENGE.as_bytes());
    }

    #[test]
    fn test_auth_payload_refuses_other_lengths() {
        assert_eq!(auth_payload(""), None);
        assert_eq!(auth_payload(&CHALLENGE[..45]), None);
        assert_eq!(auth_payload(&format!("{CHALLENGE}0")), None);
    }

    #[test]
    fn test_auth_proof() {
        let keypair = Keypair::new();
        let proof = auth_proof(CHALLENGE.to_string(), &keypair).unwrap();
        assert_eq!(proof.challenge_to_sign, CHALLENGE);
        assert_eq!(proof.validator_pubkey, keypair.pubkey().to_string());
        let signature: Signature = proof.signature.parse().unwrap();
        assert!(signature.verify(keypair.pubkey().as_ref(), &auth_payload(CHALLENGE).unwrap()));
        // the label is part of what is signed
        assert!(!signature.verify(keypair.pubkey().as_ref(), CHALLENGE.as_bytes()));

        assert_eq!(auth_proof("challenge-1".to_string(), &keypair), None);
    }

    #[test]
    fn test_batches_to_bam() {
        let yuca = yuca_batches();
        let mut next = 100;
        let mut seen = vec![];
        let bam = batches_to_bam(yuca.clone(), |batch| {
            seen.push((batch.seq_id, batch.max_schedule_slot));
            next += 1;
            next
        });
        assert_eq!(seen, [(7, 312_000_124), (7, 312_000_125), (9, 312_000_125)]);
        assert_eq!(
            bam.batches.iter().map(|b| b.seq_id).collect::<Vec<_>>(),
            [101, 102, 103]
        );
        assert!(bam.mss_padding.is_empty());

        // apart from the seq_ids, the same message on the wire
        let mut renumbered = yuca;
        for (batch, bam_batch) in renumbered.batches.iter_mut().zip(&bam.batches) {
            batch.seq_id = bam_batch.seq_id;
        }
        assert_eq!(bam.encode_to_vec(), renumbered.encode_to_vec());
    }

    #[test]
    fn test_batches_to_bam_shares_packet_data() {
        let yuca = yuca_batches();
        let data = yuca.batches[0].packets[0].data.clone();
        let bam = batches_to_bam(yuca, |batch| batch.seq_id);
        assert_eq!(bam.batches[0].packets[0].data.as_ptr(), data.as_ptr());
    }

    #[test]
    fn test_batches_to_bam_empty() {
        let bam = batches_to_bam(
            yuca_types::MultipleAtomicTxnBatch::default(),
            |_| unreachable!(),
        );
        assert!(bam.batches.is_empty());
    }

    fn bam_results() -> Vec<bam_types::AtomicTxnBatchResult> {
        let not_committed = |seq_id, reason| bam_types::AtomicTxnBatchResult {
            seq_id,
            result: Some(atomic_txn_batch_result::Result::NotCommitted(
                bam_types::NotCommitted {
                    reason: Some(reason),
                },
            )),
        };
        vec![
            bam_types::AtomicTxnBatchResult {
                seq_id: 1,
                result: Some(atomic_txn_batch_result::Result::Committed(
                    bam_types::Committed {
                        transaction_results: vec![
                            bam_types::TransactionCommittedResult {
                                cus_consumed: 1500,
                                feepayer_balance_lamports: 1_000_000_000,
                                loaded_accounts_data_size: 4096,
                                execution_success: true,
                            },
                            bam_types::TransactionCommittedResult {
                                cus_consumed: 300,
                                ..bam_types::TransactionCommittedResult::default()
                            },
                        ],
                    },
                )),
            },
            not_committed(
                2,
                Reason::TransactionError(bam_types::TransactionError {
                    index: 1,
                    reason: TransactionErrorReason::CommitCancelled as i32,
                }),
            ),
            not_committed(
                3,
                Reason::SchedulingError(SchedulingError::PohTimeout as i32),
            ),
            not_committed(
                4,
                Reason::SchedulingError(SchedulingError::ContainerFull as i32),
            ),
            not_committed(
                5,
                Reason::GenericInvalid(bam_types::GenericInvalid {
                    message: "batch execution failed".to_string(),
                }),
            ),
            not_committed(
                6,
                Reason::DeserializationError(bam_types::DeserializationError {
                    index: 2,
                    reason: DeserializationErrorReason::VoteTransactionFailure as i32,
                }),
            ),
            bam_types::AtomicTxnBatchResult {
                seq_id: 7,
                result: None,
            },
        ]
    }

    #[test]
    fn test_result_to_yuca() {
        for bam in bam_results() {
            let yuca = result_to_yuca(bam.clone(), bam.seq_id + 1000, 85);
            assert_eq!(yuca.seq_id, bam.seq_id + 1000);
            assert_eq!(yuca.leader_residence_us, 85);

            // apart from seq_id and residence, the same message on the wire
            let bare = result_to_yuca(bam.clone(), bam.seq_id, 0);
            assert_eq!(bare.encode_to_vec(), bam.encode_to_vec());
        }
    }

    #[test]
    fn test_result_to_yuca_residence_on_wire() {
        let bam = bam_results().swap_remove(2);
        let yuca = result_to_yuca(bam, 9, 12);
        let decoded = yuca_types::AtomicTxnBatchResult::decode(&*yuca.encode_to_vec()).unwrap();
        assert_eq!(decoded, yuca);
        assert_eq!(decoded.leader_residence_us, 12);
    }

    /// The `i32`s pass through, so every value must mean the same in both enums.
    #[test]
    fn test_enums_match() {
        for value in 0..=i32::from(u8::MAX) {
            assert_eq!(
                TransactionErrorReason::try_from(value).map(|v| v.as_str_name()),
                YucaTransactionErrorReason::try_from(value).map(|v| v.as_str_name()),
                "TransactionErrorReason {value}"
            );
            assert_eq!(
                SchedulingError::try_from(value).map(|v| v.as_str_name()),
                YucaSchedulingError::try_from(value).map(|v| v.as_str_name()),
                "SchedulingError {value}"
            );
            assert_eq!(
                DeserializationErrorReason::try_from(value).map(|v| v.as_str_name()),
                YucaDeserializationErrorReason::try_from(value).map(|v| v.as_str_name()),
                "DeserializationErrorReason {value}"
            );
        }
    }

    #[test]
    fn test_leader_state_to_yuca() {
        let now = Instant::now();
        let state = YucaLeaderState {
            slot: 100,
            tick: 4,
            slot_cu_budget_remaining: 9,
            parent: Some((99, solana_hash::Hash::new_from_array([3; 32]).into())),
            slot_end: now + std::time::Duration::from_millis(300),
        };
        let wire = leader_state_to_yuca(&state, now).unwrap();
        assert_eq!(
            wire,
            yuca_types::LeaderState {
                slot: 100,
                tick: 4,
                slot_cu_budget_remaining: 9,
                parent_slot: Some(99),
                parent_block_id: Some(vec![3; 32]),
                atomic_batches_enabled: None,
                slot_remaining_ns: Some(300_000_000),
            }
        );

        // No parent block id yet: no parent.
        let wire = leader_state_to_yuca(
            &YucaLeaderState {
                parent: None,
                ..state
            },
            now,
        )
        .unwrap();
        assert_eq!((wire.parent_slot, wire.parent_block_id), (None, None));

        // Over: 0 within the grace, dropped after it.
        let late = state.slot_end + std::time::Duration::from_millis(5);
        assert_eq!(
            leader_state_to_yuca(&state, late)
                .unwrap()
                .slot_remaining_ns,
            Some(0)
        );
        let later = state.slot_end + std::time::Duration::from_millis(11);
        assert_eq!(leader_state_to_yuca(&state, later), None);
    }

    #[test]
    fn test_forwarded_bundle() {
        use solana_perf::packet::BytesPacket;
        let bundle_of = |packets: &[Vec<u8>]| {
            PacketBatch::from(
                packets
                    .iter()
                    .map(|data| BytesPacket::from_bytes(None, data.clone()))
                    .collect::<Vec<_>>(),
            )
        };
        let legacy = |size: usize| vec![7u8; size];
        let v1 = |size: usize| {
            let mut data = vec![7u8; size];
            data[0] = V1_PREFIX;
            data
        };
        let bundle =
            |sizes: &[usize]| bundle_of(&sizes.iter().map(|&s| legacy(s)).collect::<Vec<_>>());
        let fee_info = BlockBuilderFeeInfo {
            block_builder: solana_pubkey::Pubkey::new_from_array([1; 32]),
            block_builder_commission: 7,
        };
        let forwarded = forwarded_bundle(&bundle(&[10, PACKET_DATA_SIZE]), 5, &fee_info).unwrap();
        assert_eq!(forwarded.bundle_id, 5);
        assert_eq!(forwarded.commission, 7);
        assert_eq!(
            forwarded.commission_pubkey,
            fee_info.block_builder.to_string()
        );
        assert_eq!(forwarded.packets.len(), 2);
        assert_eq!(forwarded.packets[0].data.as_ref(), [7; 10]);
        assert_eq!(
            forwarded.packets[1].meta,
            Some(yuca_types::Meta {
                size: PACKET_DATA_SIZE as u64,
                flags: Some(yuca_types::PacketFlags {
                    simple_vote_tx: false,
                    revert_on_error: true,
                }),
            })
        );
        assert!(forwarded_bundle(&bundle(&[10; 5]), 0, &fee_info).is_ok());

        // A v1 transaction goes up to 4096 bytes, as the BAM path takes it back.
        let forwarded = forwarded_bundle(
            &bundle_of(&[legacy(10), v1(MAX_TRANSACTION_SIZE)]),
            0,
            &fee_info,
        )
        .unwrap();
        assert_eq!(forwarded.packets[1].data.as_ref(), v1(MAX_TRANSACTION_SIZE));
        assert_eq!(
            forwarded.packets[1].meta.as_ref().unwrap().size,
            MAX_TRANSACTION_SIZE as u64
        );

        for (packets, drop) in [
            (vec![], BundleDrop::PacketCount),
            (vec![legacy(10); 6], BundleDrop::PacketCount),
            (vec![legacy(10), legacy(0)], BundleDrop::Discarded),
            (vec![legacy(PACKET_DATA_SIZE + 1)], BundleDrop::Oversized),
            (
                vec![legacy(10), v1(MAX_TRANSACTION_SIZE + 1)],
                BundleDrop::Oversized,
            ),
        ] {
            assert_eq!(
                forwarded_bundle(&bundle_of(&packets), 0, &fee_info),
                Err(drop),
                "{:?}",
                packets.iter().map(Vec::len).collect::<Vec<_>>()
            );
        }
        // The Block Engine stage discards a packet whose meta claims more than its data.
        use jito_protos::proto::packet;
        let discarded = PacketBatch::from(vec![crate::proto_packet_to_packet(packet::Packet {
            data: v1(100).into(),
            meta: Some(packet::Meta {
                size: 101,
                ..Default::default()
            }),
        })]);
        assert_eq!(
            forwarded_bundle(&discarded, 0, &fee_info),
            Err(BundleDrop::Discarded)
        );
    }

    fn socket(ip: &str, port: u32) -> Option<Socket> {
        Some(Socket {
            ip: ip.to_string(),
            port,
        })
    }

    #[test]
    fn test_tpu_addrs() {
        let config = YucaConfig {
            tpu_sock: socket("10.0.0.1", 8003),
            tpu_fwd_sock: socket("10.0.0.1", 8004),
            shred_socks: vec![],
        };
        assert_eq!(
            tpu_addrs(&config),
            Some((
                "10.0.0.1:8003".parse().unwrap(),
                "10.0.0.1:8004".parse().unwrap()
            ))
        );

        let with_fwd = |tpu_fwd_sock| YucaConfig {
            tpu_fwd_sock,
            ..config.clone()
        };
        assert_eq!(tpu_addrs(&with_fwd(None)), None);
        assert!(tpu_addrs(&with_fwd(socket("10.0.0.1", 65529))).is_some());
        for bad in [
            socket("10.0.0.1", 65530),
            socket("10.0.0.1", 0),
            socket("10.0.0.1", 70000),
            socket("0.0.0.0", 8004),
            socket("224.0.0.1", 8004),
            socket("255.255.255.255", 8004),
            socket("2001:db8::1", 8004),
            socket("host.example", 8004),
            socket("10.0.0.1:8004", 8004),
            socket("", 8004),
        ] {
            assert_eq!(tpu_addrs(&with_fwd(bad.clone())), None, "{bad:?}");
        }
    }

    #[test]
    fn test_shred_addrs() {
        let config = YucaConfig {
            tpu_sock: None,
            tpu_fwd_sock: None,
            shred_socks: [
                ("10.0.0.2", 8001),
                ("2001:db8::1", 8002),
                ("10.0.0.2", 8001),
                ("10.0.0.3", 65535),
                ("0.0.0.0", 8001),
                ("10.0.0.3", 0),
            ]
            .into_iter()
            .filter_map(|(ip, port)| socket(ip, port))
            .collect(),
        };
        assert_eq!(
            shred_addrs(&config).as_slice(),
            [
                "10.0.0.2:8001".parse::<SocketAddr>().unwrap(),
                "10.0.0.3:65535".parse().unwrap()
            ]
        );
    }

    #[test]
    fn test_shred_addrs_limit() {
        let config = YucaConfig {
            tpu_sock: None,
            tpu_fwd_sock: None,
            shred_socks: (1..=40)
                .filter_map(|port| socket("10.0.0.2", port))
                .collect(),
        };
        let addrs = shred_addrs(&config);
        assert_eq!(addrs.len(), MAX_SHRED_RECEIVER_ADDRESSES);
        assert_eq!(addrs.last().unwrap().port(), 32);
    }
}
