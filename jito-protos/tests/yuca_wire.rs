//! The YucaApi messages speak the builder's bytes. Every vector is protoc `--encode` of the
//! values shown, the bytes the builder's generated nanopb code writes for them; those of the
//! first protocol are ported from the Firedancer client (yuca-gg/fireyuca,
//! src/disco/yucacl/proto/test_yucacl_proto.c). A message the client sends must encode to its
//! vector byte for byte; every vector must decode, and what it decodes to must encode back to it.

use {
    jito_protos::proto::{
        yuca_api::{
            AuthChallengeRequest, AuthChallengeResponse, ConfigRequest, ConfigResponse,
            ForwardBundlesAck, ForwardBundlesMessage, SchedulerMessage, SchedulerMessageV0,
            SchedulerResponse, SchedulerResponseV0, forward_bundles_message,
            scheduler_message::VersionedMsg as MsgVersion, scheduler_message_v0::Msg,
            scheduler_response::VersionedMsg as RespVersion, scheduler_response_v0::Resp,
            yuca_api_server,
        },
        yuca_types::{
            AtomicTxnBatch, AtomicTxnBatchResult, AuthProof, BuilderHeartBeat, ClientSlotReport,
            Committed, ForwardedBundle, ForwardedTransaction, ForwardedTransactions, LeaderState,
            Meta, MultipleAtomicTxnBatch, MultipleAtomicTxnBatchResult, NotCommitted, Packet,
            PacketFlags, Ping, Pong, SchedulingError, Socket, TransactionCommittedResult,
            TransactionError, TransactionErrorReason, TxnSource, ValidatorHeartBeat, YucaConfig,
            atomic_txn_batch_result, not_committed::Reason,
        },
    },
    prost::Message,
    std::fmt::Debug,
};

// Sent by the client

/// SchedulerMessage { v0 { auth_proof { challenge_to_sign "challenge-1", validator_pubkey
/// "pubkey", signature "signature", capabilities 3 } } }
/// `holds_later_slot_batches` false is not on the wire.
const AUTH_PROOF_BYTES: [u8; 38] = [
    0x0a, 0x24, 0x22, 0x22, 0x0a, 0x0b, 0x63, 0x68, 0x61, 0x6c, 0x6c, 0x65, 0x6e, 0x67, 0x65, 0x2d,
    0x31, 0x12, 0x06, 0x70, 0x75, 0x62, 0x6b, 0x65, 0x79, 0x1a, 0x09, 0x73, 0x69, 0x67, 0x6e, 0x61,
    0x74, 0x75, 0x72, 0x65, 0x28, 0x03,
];

/// SchedulerMessage { v0 { heart_beat { time_sent_microseconds 1760000000123456 } } }
const HEART_BEAT_BYTES: [u8; 13] = [
    0x0a, 0x0b, 0x0a, 0x09, 0x08, 0xc0, 0xc4, 0xbf, 0xf6, 0xde, 0x96, 0x90, 0x03,
];

/// SchedulerMessage { v0 { pong { id 3735928559 } } }
const PONG_BYTES: [u8; 10] = [0x0a, 0x08, 0x2a, 0x06, 0x08, 0xef, 0xfd, 0xb6, 0xf5, 0x0d];

/// SchedulerMessage { v0 { leader_state { slot 312000123, tick 17, slot_cu_budget_remaining
/// 47000000, parent_slot 312000121, parent_block_id 01..20, atomic_batches_enabled false,
/// slot_remaining_ns 199900000 } } }
const LEADER_STATE_BYTES: [u8; 64] = [
    0x0a, 0x3e, 0x12, 0x3c, 0x08, 0xfb, 0xfc, 0xe2, 0x94, 0x01, 0x10, 0x11, 0x18, 0xc0, 0xd3, 0xb4,
    0x16, 0x20, 0xf9, 0xfc, 0xe2, 0x94, 0x01, 0x2a, 0x20, 0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07,
    0x08, 0x09, 0x0a, 0x0b, 0x0c, 0x0d, 0x0e, 0x0f, 0x10, 0x11, 0x12, 0x13, 0x14, 0x15, 0x16, 0x17,
    0x18, 0x19, 0x1a, 0x1b, 0x1c, 0x1d, 0x1e, 0x1f, 0x20, 0x30, 0x00, 0x40, 0xe0, 0xf6, 0xa8, 0x5f,
];

/// SchedulerMessage { v0 { multiple_atomic_txn_batch_result {
///   results { seq_id 7, committed {
///               transaction_results { cus_consumed 1500, feepayer_balance_lamports 1000000000,
///                                     loaded_accounts_data_size 4096, execution_success true }
///               transaction_results { cus_consumed 300 } },
///             leader_residence_us 85 }
///   results { seq_id 8, not_committed { transaction_error { index 1,
///             reason INSUFFICIENT_FUNDS_FOR_FEE } }, leader_residence_us 12 }
///   results { seq_id 9, not_committed { scheduling_error POH_TIMEOUT } } } } }
/// POH_TIMEOUT is 0, on the wire all the same: a set oneof member always is.
const RESULTS_BYTES: [u8; 55] = [
    0x0a, 0x35, 0x1a, 0x33, 0x0a, 0x1b, 0x08, 0x07, 0x12, 0x15, 0x0a, 0x0e, 0x08, 0xdc, 0x0b, 0x10,
    0x80, 0x94, 0xeb, 0xdc, 0x03, 0x18, 0x80, 0x20, 0x20, 0x01, 0x0a, 0x03, 0x08, 0xac, 0x02, 0x20,
    0x55, 0x0a, 0x0c, 0x08, 0x08, 0x1a, 0x06, 0x0a, 0x04, 0x08, 0x01, 0x10, 0x04, 0x20, 0x0c, 0x0a,
    0x06, 0x08, 0x09, 0x1a, 0x02, 0x10, 0x00,
];

/// ForwardBundlesMessage { auth_proof { challenge_to_sign "chal", validator_pubkey "pub",
/// signature "sig" } }
const FWD_PROOF_BYTES: [u8; 18] = [
    0x0a, 0x10, 0x0a, 0x04, 0x63, 0x68, 0x61, 0x6c, 0x12, 0x03, 0x70, 0x75, 0x62, 0x1a, 0x03, 0x73,
    0x69, 0x67,
];

/// ForwardBundlesMessage { forwarded_bundle {
///   packets { data 01 02 03, meta { size 3 } }
///   packets { data 04 05,    meta { size 2, flags { revert_on_error } } }
///   bundle_id 4242, commission 5, commission_pubkey "key" } }
const FWD_BUNDLE_BYTES: [u8; 37] = [
    0x12, 0x23, 0x0a, 0x09, 0x0a, 0x03, 0x01, 0x02, 0x03, 0x12, 0x02, 0x08, 0x03, 0x0a, 0x0c, 0x0a,
    0x02, 0x04, 0x05, 0x12, 0x06, 0x08, 0x02, 0x12, 0x02, 0x10, 0x01, 0x10, 0x92, 0x21, 0x18, 0x05,
    0x22, 0x03, 0x6b, 0x65, 0x79,
];

/// ForwardBundlesMessage { forwarded_bundle { packets { data 01 02 03, meta { size 3 } },
/// bundle_id 4242, commission 5, commission_pubkey "key", be_rx_delay_us 250000, hold_us 120 } }
const FWD_BUNDLE_AGE_BYTES: [u8; 29] = [
    0x12, 0x1b, 0x0a, 0x09, 0x0a, 0x03, 0x01, 0x02, 0x03, 0x12, 0x02, 0x08, 0x03, 0x10, 0x92, 0x21,
    0x18, 0x05, 0x22, 0x03, 0x6b, 0x65, 0x79, 0x28, 0x90, 0xa1, 0x0f, 0x30, 0x78,
];

/// ForwardBundlesMessage { forwarded_transactions {
///   txns { data 01 02 03, source SOURCE_BLOCK_ENGINE, age_us 1500 }
///   txns { data 04 05,    source SOURCE_QUIC } } }
const FWD_TXNS_BYTES: [u8; 22] = [
    0x1a, 0x14, 0x0a, 0x0a, 0x0a, 0x03, 0x01, 0x02, 0x03, 0x10, 0x04, 0x18, 0xdc, 0x0b, 0x0a, 0x06,
    0x0a, 0x02, 0x04, 0x05, 0x10, 0x01,
];

/// SchedulerMessage { v0 { multiple_atomic_txn_batch_result { results { seq_id 9,
/// not_committed { scheduling_error OUTSIDE_LEADER_SLOT }, leader_residence_us 900,
/// leader_queue_us 700, leader_not_ready_us 400, leader_head_us 100 } } } }
const RESULT_WAITS_BYTES: [u8; 23] = [
    0x0a, 0x15, 0x1a, 0x13, 0x0a, 0x11, 0x08, 0x09, 0x1a, 0x02, 0x10, 0x01, 0x20, 0x84, 0x07, 0x28,
    0xbc, 0x05, 0x30, 0x90, 0x03, 0x38, 0x64,
];

/// SchedulerMessage { v0 { client_slot_report { slot 312000123,
/// local_held [0, 7, 0, 0, 653, 0], be_bundles_rx 40, be_packets_rx 653,
/// bundles_forwarded 38, bundles_dropped [1, 0, 1], txns_forwarded 600, txns_fwd_dropped 60,
/// batches [12, 11, 10, 9, 2, 0], wait_us [0, 5000, 0, 0, 300, 70000], head_conflict [0, 0, 0],
/// last_ingress_lead_us -1500, dropped_sampled 10, dropped_sigs { 01..08, 8 times } } } }
const SLOT_REPORT_BYTES: [u8; 135] = [
    0x0a, 0x84, 0x01, 0x42, 0x81, 0x01, 0x08, 0xfb, 0xfc, 0xe2, 0x94, 0x01, 0x12, 0x07, 0x00, 0x07,
    0x00, 0x00, 0x8d, 0x05, 0x00, 0x18, 0x28, 0x20, 0x8d, 0x05, 0x28, 0x26, 0x32, 0x03, 0x01, 0x00,
    0x01, 0x38, 0xd8, 0x04, 0x40, 0x3c, 0x4a, 0x06, 0x0c, 0x0b, 0x0a, 0x09, 0x02, 0x00, 0x52, 0x0a,
    0x00, 0x88, 0x27, 0x00, 0x00, 0xac, 0x02, 0xf0, 0xa2, 0x04, 0x5a, 0x03, 0x00, 0x00, 0x00, 0x60,
    0xb7, 0x17, 0x78, 0x0a, 0x82, 0x01, 0x40, 0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x01,
    0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x01,
    0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x01,
    0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x01,
    0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08,
];

/// SchedulerMessage { v0 { client_slot_report { slot 312000127, held_outside_sampled 5,
/// held_outside_sigs { 02 09 09 09 09 09 09 09, 8 times } } } }
const SLOT_REPORT_HELD_OUTSIDE_BYTES: [u8; 80] = [
    0x0a, 0x4e, 0x42, 0x4c, 0x08, 0xff, 0xfc, 0xe2, 0x94, 0x01, 0x88, 0x01, 0x05, 0x92, 0x01, 0x40,
    0x02, 0x09, 0x09, 0x09, 0x09, 0x09, 0x09, 0x09, 0x02, 0x09, 0x09, 0x09, 0x09, 0x09, 0x09, 0x09,
    0x02, 0x09, 0x09, 0x09, 0x09, 0x09, 0x09, 0x09, 0x02, 0x09, 0x09, 0x09, 0x09, 0x09, 0x09, 0x09,
    0x02, 0x09, 0x09, 0x09, 0x09, 0x09, 0x09, 0x09, 0x02, 0x09, 0x09, 0x09, 0x09, 0x09, 0x09, 0x09,
    0x02, 0x09, 0x09, 0x09, 0x09, 0x09, 0x09, 0x09, 0x02, 0x09, 0x09, 0x09, 0x09, 0x09, 0x09, 0x09,
];

// Received by the client

/// AuthChallengeResponse { challenge_to_sign "challenge-1" }
const CHALLENGE_BYTES: [u8; 13] = [
    0x0a, 0x0b, 0x63, 0x68, 0x61, 0x6c, 0x6c, 0x65, 0x6e, 0x67, 0x65, 0x2d, 0x31,
];

/// ConfigResponse { yuca_config { tpu_sock { ip "10.0.0.1", port 8003 }, tpu_fwd_sock { ip
/// "10.0.0.1", port 8004 }, shred_socks { ip "10.0.0.2", port 8001 }, shred_socks { ip
/// "2001:db8::1", port 8002 } } }
const CONFIG_BYTES: [u8; 65] = [
    0x12, 0x3f, 0x1a, 0x0d, 0x0a, 0x08, 0x31, 0x30, 0x2e, 0x30, 0x2e, 0x30, 0x2e, 0x31, 0x10, 0xc3,
    0x3e, 0x22, 0x0d, 0x0a, 0x08, 0x31, 0x30, 0x2e, 0x30, 0x2e, 0x30, 0x2e, 0x31, 0x10, 0xc4, 0x3e,
    0x2a, 0x0d, 0x0a, 0x08, 0x31, 0x30, 0x2e, 0x30, 0x2e, 0x30, 0x2e, 0x32, 0x10, 0xc1, 0x3e, 0x2a,
    0x10, 0x0a, 0x0b, 0x32, 0x30, 0x30, 0x31, 0x3a, 0x64, 0x62, 0x38, 0x3a, 0x3a, 0x31, 0x10, 0xc2,
    0x3e,
];

/// SchedulerResponse { v0 { ping { id 3735928559 } } }
const PING_BYTES: [u8; 10] = [0x0a, 0x08, 0x1a, 0x06, 0x08, 0xef, 0xfd, 0xb6, 0xf5, 0x0d];

/// SchedulerResponse { v0 { heart_beat { time_sent_microseconds 1760000000123456, standby true } } }
const BUILDER_HB_BYTES: [u8; 15] = [
    0x0a, 0x0d, 0x0a, 0x0b, 0x08, 0xc0, 0xc4, 0xbf, 0xf6, 0xde, 0x96, 0x90, 0x03, 0x10, 0x01,
];

/// SchedulerResponse { v0 { heart_beat { time_sent_microseconds 1760000000123456, standby true,
/// capabilities 3 } } }
const BUILDER_HB_CAPABILITIES_BYTES: [u8; 17] = [
    0x0a, 0x0f, 0x0a, 0x0d, 0x08, 0xc0, 0xc4, 0xbf, 0xf6, 0xde, 0x96, 0x90, 0x03, 0x10, 0x01, 0x18,
    0x03,
];

/// SchedulerResponse { v0 { multiple_atomic_txn_batch {
///   batches { seq_id 7, max_schedule_slot 312000124,
///             packets { data pkt_data(1,3),   meta { size 3,   flags {} } }
///             packets { data pkt_data(2,150), meta { size 150, flags { revert_on_error } } } }
///   batches { seq_id 8, max_schedule_slot 312000125,
///             packets { data pkt_data(3,5),   meta { size 5,   flags { simple_vote_tx } } } } } } }
const BATCHES_BYTES: [u8; 222] = [
    0x0a, 0xdb, 0x01, 0x12, 0xd8, 0x01, 0x1a, 0xba, 0x01, 0x08, 0x07, 0x10, 0xfc, 0xfc, 0xe2, 0x94,
    0x01, 0x1a, 0x0b, 0x0a, 0x03, 0x1f, 0x26, 0x2d, 0x12, 0x04, 0x08, 0x03, 0x12, 0x00, 0x1a, 0xa2,
    0x01, 0x0a, 0x96, 0x01, 0x3e, 0x45, 0x4c, 0x53, 0x5a, 0x61, 0x68, 0x6f, 0x76, 0x7d, 0x84, 0x8b,
    0x92, 0x99, 0xa0, 0xa7, 0xae, 0xb5, 0xbc, 0xc3, 0xca, 0xd1, 0xd8, 0xdf, 0xe6, 0xed, 0xf4, 0xfb,
    0x02, 0x09, 0x10, 0x17, 0x1e, 0x25, 0x2c, 0x33, 0x3a, 0x41, 0x48, 0x4f, 0x56, 0x5d, 0x64, 0x6b,
    0x72, 0x79, 0x80, 0x87, 0x8e, 0x95, 0x9c, 0xa3, 0xaa, 0xb1, 0xb8, 0xbf, 0xc6, 0xcd, 0xd4, 0xdb,
    0xe2, 0xe9, 0xf0, 0xf7, 0xfe, 0x05, 0x0c, 0x13, 0x1a, 0x21, 0x28, 0x2f, 0x36, 0x3d, 0x44, 0x4b,
    0x52, 0x59, 0x60, 0x67, 0x6e, 0x75, 0x7c, 0x83, 0x8a, 0x91, 0x98, 0x9f, 0xa6, 0xad, 0xb4, 0xbb,
    0xc2, 0xc9, 0xd0, 0xd7, 0xde, 0xe5, 0xec, 0xf3, 0xfa, 0x01, 0x08, 0x0f, 0x16, 0x1d, 0x24, 0x2b,
    0x32, 0x39, 0x40, 0x47, 0x4e, 0x55, 0x5c, 0x63, 0x6a, 0x71, 0x78, 0x7f, 0x86, 0x8d, 0x94, 0x9b,
    0xa2, 0xa9, 0xb0, 0xb7, 0xbe, 0xc5, 0xcc, 0xd3, 0xda, 0xe1, 0xe8, 0xef, 0xf6, 0xfd, 0x04, 0x0b,
    0x12, 0x19, 0x20, 0x27, 0x2e, 0x35, 0x3c, 0x43, 0x4a, 0x51, 0x12, 0x07, 0x08, 0x96, 0x01, 0x12,
    0x02, 0x10, 0x01, 0x1a, 0x19, 0x08, 0x08, 0x10, 0xfd, 0xfc, 0xe2, 0x94, 0x01, 0x1a, 0x0f, 0x0a,
    0x05, 0x5d, 0x64, 0x6b, 0x72, 0x79, 0x12, 0x06, 0x08, 0x05, 0x12, 0x02, 0x08, 0x01,
];

/// ForwardBundlesAck { bundles_received 300 }
const ACK_BYTES: [u8; 3] = [0x08, 0xac, 0x02];

/// `msg` encodes to exactly `gold`.
fn encode_eq<M: Message>(msg: &M, gold: &[u8]) {
    assert_eq!(msg.encode_to_vec(), gold);
}

/// `gold` decodes to `expect`, which encodes back to `gold`.
fn decode_rt<M: Message + Default + PartialEq + Debug>(gold: &[u8], expect: &M) {
    let got = M::decode(gold).unwrap();
    assert_eq!(&got, expect);
    encode_eq(&got, gold);
}

/// Both directions: `msg` encodes to `gold` and `gold` decodes to `msg`.
fn wire_eq<M: Message + Default + PartialEq + Debug>(msg: &M, gold: &[u8]) {
    encode_eq(msg, gold);
    decode_rt(gold, msg);
}

fn sched_msg(msg: Msg) -> SchedulerMessage {
    SchedulerMessage {
        versioned_msg: Some(MsgVersion::V0(SchedulerMessageV0 { msg: Some(msg) })),
    }
}

fn sched_resp(resp: Resp) -> SchedulerResponse {
    SchedulerResponse {
        versioned_msg: Some(RespVersion::V0(SchedulerResponseV0 { resp: Some(resp) })),
    }
}

fn packet(data: Vec<u8>, flags: Option<PacketFlags>) -> Packet {
    Packet {
        meta: Some(Meta {
            size: data.len() as u64,
            flags,
        }),
        data: data.into(),
    }
}

/// A test packet's payload: (seed*31 + i*7) mod 256.
fn pkt_data(seed: usize, size: usize) -> Vec<u8> {
    (0..size).map(|i| (seed * 31 + i * 7) as u8).collect()
}

#[test]
fn test_auth_proof() {
    let proof = AuthProof {
        challenge_to_sign: "challenge-1".to_string(),
        validator_pubkey: "pubkey".to_string(),
        signature: "signature".to_string(),
        holds_later_slot_batches: false,
        capabilities: 3,
    };
    wire_eq(&sched_msg(Msg::AuthProof(proof)), &AUTH_PROOF_BYTES);
}

#[test]
fn test_heart_beat() {
    let heart_beat = ValidatorHeartBeat {
        time_sent_microseconds: 1_760_000_000_123_456,
    };
    wire_eq(&sched_msg(Msg::HeartBeat(heart_beat)), &HEART_BEAT_BYTES);
}

#[test]
fn test_pong() {
    let pong = Pong { id: 3_735_928_559 };
    wire_eq(&sched_msg(Msg::Pong(pong)), &PONG_BYTES);
}

#[test]
fn test_leader_state() {
    let leader_state = LeaderState {
        slot: 312_000_123,
        tick: 17,
        slot_cu_budget_remaining: 47_000_000,
        parent_slot: Some(312_000_121),
        parent_block_id: Some((1..=32).collect()),
        // present and false: on the wire, unlike an unset field
        atomic_batches_enabled: Some(false),
        slot_remaining_ns: Some(199_900_000),
    };
    wire_eq(
        &sched_msg(Msg::LeaderState(leader_state)),
        &LEADER_STATE_BYTES,
    );
}

#[test]
fn test_results() {
    let committed = Committed {
        transaction_results: vec![
            TransactionCommittedResult {
                cus_consumed: 1500,
                feepayer_balance_lamports: 1_000_000_000,
                loaded_accounts_data_size: 4096,
                execution_success: true,
            },
            TransactionCommittedResult {
                cus_consumed: 300,
                ..TransactionCommittedResult::default()
            },
        ],
    };
    let not_committed = |reason| {
        Some(atomic_txn_batch_result::Result::NotCommitted(
            NotCommitted {
                reason: Some(reason),
            },
        ))
    };
    let results = MultipleAtomicTxnBatchResult {
        results: vec![
            AtomicTxnBatchResult {
                seq_id: 7,
                result: Some(atomic_txn_batch_result::Result::Committed(committed)),
                leader_residence_us: 85,
                ..AtomicTxnBatchResult::default()
            },
            AtomicTxnBatchResult {
                seq_id: 8,
                result: not_committed(Reason::TransactionError(TransactionError {
                    index: 1,
                    reason: TransactionErrorReason::InsufficientFundsForFee as i32,
                })),
                leader_residence_us: 12,
                ..AtomicTxnBatchResult::default()
            },
            AtomicTxnBatchResult {
                seq_id: 9,
                result: not_committed(Reason::SchedulingError(SchedulingError::PohTimeout as i32)),
                leader_residence_us: 0,
                ..AtomicTxnBatchResult::default()
            },
        ],
    };
    wire_eq(
        &sched_msg(Msg::MultipleAtomicTxnBatchResult(results)),
        &RESULTS_BYTES,
    );
}

#[test]
fn test_forward_bundles() {
    let proof = AuthProof {
        challenge_to_sign: "chal".to_string(),
        validator_pubkey: "pub".to_string(),
        signature: "sig".to_string(),
        ..AuthProof::default()
    };
    let msg = ForwardBundlesMessage {
        msg: Some(forward_bundles_message::Msg::AuthProof(proof)),
    };
    wire_eq(&msg, &FWD_PROOF_BYTES);

    let bundle = ForwardedBundle {
        packets: vec![
            packet(vec![1, 2, 3], None),
            packet(
                vec![4, 5],
                Some(PacketFlags {
                    simple_vote_tx: false,
                    revert_on_error: true,
                }),
            ),
        ],
        bundle_id: 4242,
        commission: 5,
        commission_pubkey: "key".to_string(),
        ..ForwardedBundle::default()
    };
    let msg = ForwardBundlesMessage {
        msg: Some(forward_bundles_message::Msg::ForwardedBundle(bundle)),
    };
    wire_eq(&msg, &FWD_BUNDLE_BYTES);
}

#[test]
fn test_requests() {
    // both requests are empty messages: nothing on the wire
    encode_eq(&AuthChallengeRequest {}, &[]);
    encode_eq(&ConfigRequest {}, &[]);
}

#[test]
fn test_challenge() {
    let challenge = AuthChallengeResponse {
        challenge_to_sign: "challenge-1".to_string(),
    };
    decode_rt(&CHALLENGE_BYTES, &challenge);
}

#[test]
fn test_config() {
    let socket = |ip: &str, port| Socket {
        ip: ip.to_string(),
        port,
    };
    let config = ConfigResponse {
        yuca_config: Some(YucaConfig {
            tpu_sock: Some(socket("10.0.0.1", 8003)),
            tpu_fwd_sock: Some(socket("10.0.0.1", 8004)),
            shred_socks: vec![socket("10.0.0.2", 8001), socket("2001:db8::1", 8002)],
        }),
    };
    decode_rt(&CONFIG_BYTES, &config);
}

#[test]
fn test_ping() {
    decode_rt(
        &PING_BYTES,
        &sched_resp(Resp::Ping(Ping { id: 3_735_928_559 })),
    );
}

#[test]
fn test_builder_heart_beat() {
    let heart_beat = BuilderHeartBeat {
        time_sent_microseconds: 1_760_000_000_123_456,
        standby: true,
        capabilities: 0,
    };
    decode_rt(&BUILDER_HB_BYTES, &sched_resp(Resp::HeartBeat(heart_beat)));
    // A builder that takes forwarded transactions and slot reports says so.
    let heart_beat = BuilderHeartBeat {
        capabilities: 3,
        ..heart_beat
    };
    decode_rt(
        &BUILDER_HB_CAPABILITIES_BYTES,
        &sched_resp(Resp::HeartBeat(heart_beat)),
    );
}

#[test]
fn test_forwarded_transactions() {
    let txns = ForwardedTransactions {
        txns: vec![
            ForwardedTransaction {
                data: vec![1, 2, 3],
                source: TxnSource::SourceBlockEngine as i32,
                age_us: 1500,
            },
            ForwardedTransaction {
                data: vec![4, 5],
                source: TxnSource::SourceQuic as i32,
                age_us: 0,
            },
        ],
    };
    let msg = ForwardBundlesMessage {
        msg: Some(forward_bundles_message::Msg::ForwardedTransactions(txns)),
    };
    wire_eq(&msg, &FWD_TXNS_BYTES);
}

#[test]
fn test_bundle_ages() {
    let bundle = ForwardedBundle {
        packets: vec![packet(vec![1, 2, 3], None)],
        bundle_id: 4242,
        commission: 5,
        commission_pubkey: "key".to_string(),
        be_rx_delay_us: 250_000,
        hold_us: 120,
    };
    let msg = ForwardBundlesMessage {
        msg: Some(forward_bundles_message::Msg::ForwardedBundle(bundle)),
    };
    wire_eq(&msg, &FWD_BUNDLE_AGE_BYTES);
}

#[test]
fn test_result_waits() {
    let results = MultipleAtomicTxnBatchResult {
        results: vec![AtomicTxnBatchResult {
            seq_id: 9,
            result: Some(atomic_txn_batch_result::Result::NotCommitted(
                NotCommitted {
                    reason: Some(Reason::SchedulingError(
                        SchedulingError::OutsideLeaderSlot as i32,
                    )),
                },
            )),
            leader_residence_us: 900,
            leader_queue_us: 700,
            leader_not_ready_us: 400,
            leader_head_us: 100,
        }],
    };
    wire_eq(
        &sched_msg(Msg::MultipleAtomicTxnBatchResult(results)),
        &RESULT_WAITS_BYTES,
    );
}

#[test]
fn test_client_slot_report() {
    let report = ClientSlotReport {
        slot: 312_000_123,
        local_held: vec![0, 7, 0, 0, 653, 0],
        be_bundles_rx: 40,
        be_packets_rx: 653,
        bundles_forwarded: 38,
        bundles_dropped: vec![1, 0, 1],
        txns_forwarded: 600,
        txns_fwd_dropped: 60,
        batches: vec![12, 11, 10, 9, 2, 0],
        wait_us: vec![0, 5000, 0, 0, 300, 70_000],
        head_conflict: vec![0, 0, 0],
        last_ingress_lead_us: -1500,
        dropped_sampled: 10,
        dropped_sigs: vec![[1, 2, 3, 4, 5, 6, 7, 8].repeat(8)],
        ..ClientSlotReport::default()
    };
    wire_eq(
        &sched_msg(Msg::ClientSlotReport(report)),
        &SLOT_REPORT_BYTES,
    );

    let report = ClientSlotReport {
        slot: 312_000_127,
        held_outside_sampled: 5,
        held_outside_sigs: vec![[2, 9, 9, 9, 9, 9, 9, 9].repeat(8)],
        ..ClientSlotReport::default()
    };
    wire_eq(
        &sched_msg(Msg::ClientSlotReport(report)),
        &SLOT_REPORT_HELD_OUTSIDE_BYTES,
    );
}

#[test]
fn test_batches() {
    let flags = |simple_vote_tx, revert_on_error| {
        Some(PacketFlags {
            simple_vote_tx,
            revert_on_error,
        })
    };
    let batches = MultipleAtomicTxnBatch {
        batches: vec![
            AtomicTxnBatch {
                seq_id: 7,
                max_schedule_slot: 312_000_124,
                packets: vec![
                    packet(pkt_data(1, 3), flags(false, false)),
                    packet(pkt_data(2, 150), flags(false, true)),
                ],
            },
            AtomicTxnBatch {
                seq_id: 8,
                max_schedule_slot: 312_000_125,
                packets: vec![packet(pkt_data(3, 5), flags(true, false))],
            },
        ],
    };
    decode_rt(
        &BATCHES_BYTES,
        &sched_resp(Resp::MultipleAtomicTxnBatch(batches)),
    );
}

#[test]
fn test_ack() {
    decode_rt(
        &ACK_BYTES,
        &ForwardBundlesAck {
            bundles_received: 300,
        },
    );
}

/// The gRPC paths are /yuca_api.YucaApi/<method>, as the builder serves them.
#[test]
fn test_service_name() {
    assert_eq!(yuca_api_server::SERVICE_NAME, "yuca_api.YucaApi");
}
