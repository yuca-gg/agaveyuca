# AgaveYuca

AgaveYuca is jito-solana with a client of the Yuca block builder: while the validator leads,
the builder schedules its block and the validator executes what it sends. It is the Agave
counterpart of FireYuca (Firedancer with the `yucacl` tile, `https://github.com/yuca-gg/fireyuca`),
against the same builder and protocol (YucaApi).

Product branches are `<jito-solana tag>+agaveyuca` (today `v4.5.0-jito+agaveyuca`), releases
`<jito-solana tag>+agaveyuca.N`, in `https://github.com/yuca-gg/agaveyuca`. The code is in
`core/src/yuca_*.rs`. The client takes the place of Jito's BAM connection: the builder's batches
go to the same scheduler, so Yuca mode shuts BAM out, at startup and at run time.

The build announces gossip client ID 18, `AgaveYuca`, with or without `--yuca-builders`.

## Running it

### Prerequisites

The host, its tuning and the user the validator runs as are those of jito-solana `v4.5.0-jito`:
the client adds no requirement, no key but the validator's identity, which signs the builder's
challenge, and no listening port.

A builder builds only once the Block Engine has reported a block builder (see "What it does"), so
the validator runs with its Block Engine flags (`--block-engine-url` and the tip program flags) as
a jito-solana validator does. Without a Block Engine the client connects and the stock path builds
every block.

### Install

`v4.5.0-jito+agaveyuca` has no release yet, so there is nothing to download: build
`agave-validator` from the branch, as a release will (`.goreleaser.yaml`):

```sh
git clone --recurse-submodules --branch 'v4.5.0-jito+agaveyuca' \
    https://github.com/yuca-gg/agaveyuca
cd agaveyuca
CARGO_PROFILE_RELEASE_LTO=fat CARGO_PROFILE_RELEASE_CODEGEN_UNITS=1 \
    ./cargo build --release --locked --package agave-validator --bin agave-validator
install -m 0755 target/release/agave-validator /usr/local/bin/agave-validator
agave-validator --version
```

`agave-validator --version` ends with `client:AgaveYuca`. The build is fat LTO for x86-64-v2, and
the other jito-solana tools are not part of it.

A release will carry that binary as `agave-validator-linux-amd64`, for a host with glibc 2.38 or
newer, and its checksums as `agaveyuca_<version>_checksums.txt`.

### Configure

The builder's operator gives you the address of each builder, `host:port` (the builder listens on
TCP 18200 unless its `[yuca] port` says otherwise). Give them, for each validator that connects:

- its identity public key. A builder admits only the identities on its allowlist and answers any
  other `validator is not in the allowlist`;
- the IP address it connects from, for the builder's firewall, which should let in only the
  leaders' validators.

Then add the flags to the validator's command line:

```
agave-validator ... \
    --yuca-builders <primary host:port>[,<secondary host:port>] \
    [--yuca-bundle-streams 1..4]
```

- One or two builders, in order of preference, each a hostname or an IPv4 address with its port,
  resolved once at startup. The same builder twice, by name or by resolved address, is refused,
  and so is an address with a scheme (`http://`, `https://`).
- `--yuca-bundle-streams` is how many ForwardBundles streams each session opens for the Block
  Engine's bundles, 1 by default. The builder takes up to its own `[yuca] bundle_streams` (4 by
  default) and refuses more.
- Refused at startup with `--bam-url` (`Yuca conflicts with BAM`) or
  `--enable-scheduler-bindings` (`Yuca conflicts with external scheduler bindings`).
- The Block Engine and relayer flags stay as they are: the Block Engine stays connected and its
  bundles are forwarded to the active builder.

The connection is plaintext gRPC over TCP: there is no TLS, on either side. The identity's
signature of the builder's challenge authenticates the validator when a session opens; nothing
authenticates the builder or protects what the two exchange after that, so the path between them
should be a private one, or one the two firewalls restrict to each other.

### Network

The client opens what it needs itself; the validator listens on nothing new.

| Direction | Protocol | Peer | What |
|---|---|---|---|
| out | TCP | each builder's `host:port` (18200 by default) | The session: one connection per builder, kept at all times |
| out | UDP | the active builder's shred receivers | This validator's shreds, in addition to what it sends the cluster, while a builder is active |

The builder's side lets this validator's IP in on its YucaApi port. While a builder owns the
block, gossip advertises the builder's TPU and TPU forwards as this validator's, so the cluster
sends this validator's transactions to the builder.

### Runtime control

Through the admin RPC, on the validator's host:

```
agave-validator --ledger <ledger> get-yuca-config
agave-validator --ledger <ledger> set-yuca-config [--enable|--disable] [--builder 0|1 --url host:port]
```

- `--disable` closes both sessions and connects none until `--enable`: the block and the TPU
  gossip advertises go back to this validator's own at once, with no grace. `--enable` connects
  both again at once.
- `--url` moves a builder to a new address and reconnects its session at once: `--builder 0` the
  primary (the default), `--builder 1` the secondary. With a single builder, `--builder 1` adds
  the secondary; a `--url` equal to the current one reconnects; the other builder's address is
  refused.
- `set-yuca-config` changes all or nothing and prints the state `get-yuca-config` prints. A change
  lasts until the next restart, which takes `--yuca-builders` again.
- Both fail with `Yuca is not running: the validator started without --yuca-builders` on a
  validator started without the flag: Yuca mode is fixed at startup.
- BAM stays shut out: `set-bam-config --bam-url <url>` is refused with `BAM conflicts with Yuca`.
  `set-block-engine-config` and `set-relayer-config` work as in jito-solana.

### Check that it works

`get-yuca-config` prints the client's state, one `key=value` a line:

```
enabled=true
url0=builder-a.example.com:18200
addr0=203.0.113.10:18200
state0=healthy
standby0=false
url1=builder-b.example.com:18200
addr1=203.0.113.11:18200
state1=healthy
standby1=true
active=0
tpu=203.0.113.10:9007
tpu_forwards=203.0.113.10:9007
bundle_streams=1
```

A session is `disconnected`, `connecting`, `authenticating`, `live` (the builder accepted the
proof) or `healthy` (live, and its config arrived). `active` is the builder that builds, `none`
if no builder does. `tpu` and `tpu_forwards` are the QUIC addresses this validator's contact info
holds now: the builder's while it owns the block, this validator's own otherwise.

In the validator's log, a start that works has these lines:

```
yuca: client enabled, builders [...]
yuca: session with builder-a.example.com:18200 live, active
yuca: primary builder builder-a.example.com:18200 live, active
yuca: the Block Engine reported a block builder
yuca: building with the primary builder builder-a.example.com:18200, from the next leader slot
```

The datapoints (see Metrics) go to the metrics database `SOLANA_METRICS_CONFIG` names and to the
log, as `datapoint: yuca_client ...` lines. With a builder active:

| Datapoint | Field | Healthy |
|---|---|---|
| `yuca_client` | `healthy`, `block_owned` | true |
| `yuca_client` | `active` | 0 or 1, the builder's index; -1 is none |
| `yuca_client-session` | `state`, `role` | `healthy`, and `active` for the builder that builds (`standby` for one in standby) |
| `yuca_client-leader_state` | `sent` | grows through each leader slot the builder owns |
| `yuca_client-batch` | `healthy_slot_fresh` | grows by one a leader slot; `healthy_slot_no_fresh` is a slot the builder owned and sent nothing for by its end |
| `yuca_client-result` | `committed` | grows: batches ran and their results went back |

From outside, RPC `getClusterNodes` shows the node's `clientId` as `AgaveYuca` on a node that
names the ID (this build, and FireYuca's), and its `tpuQuic` and
`tpuForwardsQuic` as the builder's while the builder owns the block.

### When the builder is down or late

The validator always produces its block; the cases below differ in who fills it.

- No active builder when a leader slot's bank opens (the builder down, in standby or without
  a usable TPU, the session not healthy, the client disabled, or no block builder reported by the
  Block Engine yet): the stock path builds the slot, as jito-solana does.
- The builder goes away. The session closes on a broken connection, a call unanswered for 5 s,
  6 s without a builder heartbeat (the builder sends one every 2 s), a refused proof, the builder
  ending the stream, or a result this validator could not deliver. The block goes back to the
  stock path, and the builder's batches that have not started never run. The session reconnects
  after a randomized backoff, 0.125 s at first and at most 1 s.
- The TPU follows after 5 s. Gossip keeps advertising the last active builder's TPU for 5 s
  with no active builder, so a short disconnect does not move it, then goes back to this
  validator's own (`yuca: no active builder for 5s; advertising this validator's own TPU`,
  `grace_expired` in `yuca_client-tpu`).
- The builder is active but late. A slot a builder owns holds only what the builder sent in
  time, beside this validator's votes and the tip crank: the validator does not fill it from its
  own transactions. A slot with no batch by its end counts in `healthy_slot_no_fresh`.
- A second builder. With two builders, the one whose heartbeat does not say standby builds,
  the primary if both do. When the active one goes away and the other is healthy and not in
  standby, the other builds from the next leader slot whose bank opens with it active
  (`active_switch` in `yuca_client`). A builder in standby does not take over by itself: its
  operator activates it.

To take the builder out by hand, `set-yuca-config --disable` gives the block and the TPU back to
this validator at once, with no grace.

### Moving the identity

`agave-validator set-identity` moves the client with the identity: both sessions close and the
client proves the new identity at once (`yuca: identity switched to <identity>, reconnecting`).
Move the identity between two validators as jito-solana's operators do, with the tower or vote
history file; the client adds no step. Set these up with the builder before the spare is needed:

- The staked identity is on its allowlist already. The spare proves that same identity after the
  switch, so the allowlist needs no change; the builder keeps one session per identity, and the
  spare's replaces the old one.
- The spare's IP is let in by the builder's firewall.
- The spare's own unstaked identity can be on the allowlist too: its sessions then stay up and do
  nothing, as it never leads under that identity, and a wrong address or a closed firewall shows
  before the switch. Without it the builder refuses the spare's proof until the switch, and the
  spare logs the refusal and tries again within a second.

After the switch no builder is active until the Block Engine has reported a block builder to the
new identity, which takes the few seconds its stage needs to connect again (it retries every
5 s); the stock path builds the leader slots that open before. Check with `get-yuca-config`.

## What it does

- One session per builder: the identity signs the builder's challenge
  (`X_OFF_CHAIN_YUCA_V1`), then heartbeats every 5 s, a Pong for each Ping and the builder's
  config every 5 s. A broken connection, a call unanswered for 5 s, 6 s without a builder heartbeat
  or a result dropped with the builder's stream full (see Metrics) reconnects after a randomized
  backoff (0.25 s doubling to 1 s).
- The active builder is the first healthy session that is not standby and has a usable TPU (TPU and
  TPU forwards both IPv4 unicast, on ports 1 to 65529; a later config without one keeps the one the
  builder gave before); with both building, the primary. A builder without a usable TPU never
  builds, logged once per config. A switch, mid slot included, keeps the block with the builders.
- When a builder stops building, by a switch or a hand-back, its batches that have not started are
  retired and never run (one running ends as it would), as in FireYuca. The scheduler
  drops them unanswered; one the validator refuses before the scheduler sees it (outside the leader
  slot, container full, malformed) is still answered to the builder that sent it, never as
  committed.
- A leader slot belongs to the builder that is active, owning the block, when the slot's bank
  opens, and only that builder gets the slot's leader state. A builder that becomes active mid-slot
  builds from the next slot whose bank opens with it active: the slot under way stays with whoever
  had it. After a switch between builders the block stays with the builders and the rest of that
  slot gets nothing more; from this validator, the takeover (the Block Engine drain included) waits
  for the slot's bank to close, so the stock path builds it whole: a bank with no leader state yet
  (under Alpenglow, built on the optimistic parent until ParentReady), a vote-only bank and a slot
  under way at a set-identity included.
- With an active builder the block is the builder's: its batches run in order, each atomic, and
  each gets at most one result: none if it is retired or its result is dropped (see Metrics). The
  validator runs nothing of its own but votes and the tip crank. The Block Engine queue is drained
  at the takeover and the bundles arriving while the builder owns the block are kept; with no
  builder left they run in the stock scheduler.
- The scheduler runs no batch of a slot before the tip crank, which needs the block builder the
  Block Engine reports, so until the Block Engine has reported one no builder is active and the
  stock path builds: the Block Engine down or not configured, its permission denied, or not
  reported yet, as on a spare just after set-identity, for the few seconds the Block Engine stage
  takes to connect with the new identity (it retries every 5 s). Once reported, the last block
  builder stays in use, the Block Engine gone or not.
- The leader state goes out at once on a new slot, then at most every 5 ms when it changed. It
  holds the slot, its tick, the compute left, the parent and its block id (sent again once the
  block id of the leader's own previous slot is known), and the time left in the block, at most 2
  s. Under Tower that is the slot's PoH ticks left, never more than a slot. Under Alpenglow the
  block ends relative to its leader window's start, as the block creation loop times it, so the
  window's last block can open with up to its 4 slots left; the state goes out only once the parent
  is confirmed (atomic batches enabled), never in vote-only slots.
- The active builder's TPU is advertised in gossip while it owns the block, the validator's own
  back after a 5 s grace; the builder's shred receivers are added.
- `set-identity` closes both sessions and proves the new identity at once.
- The build announces client ID 18 (`AgaveYuca`) in its gossip contact info, with or without
  `--yuca-builders`; FireYuca is 17. Started with `--bam-url` in
  place of `--yuca-builders`, it announces `AgaveBam` while BAM is connected and returns to 18 when
  BAM disconnects.

## Metrics

Datapoints every second: `yuca_client` (enabled, healthy, block owned, switches, takeover,
`takeover_deferred`: the leader slots a takeover waited for, their bank open on the stock path),
`yuca_client-session` and `yuca_client-disconnect` (per session: state, role, round trip,
heartbeats, config age), `yuca_client-leader_state`, `yuca_client-batch` (batches and their
arrival against the slot's end), `yuca_client-result`, `yuca_client-bundle`,
`yuca_client-bundle_stream`, `yuca_client-tpu`, `yuca_leader_state` and
`yuca-bundle_stage`.

`yuca_client-batch` counts `healthy_slot_fresh` and `healthy_slot_no_fresh`, the leader slots a
builder owned to their end, with a batch by their end or without. A slot the stock path keeps at
a takeover, and one left to no builder by a switch or a hand-back, is in neither.

`yuca_client-result` counts the results sent back by kind. `scheduling_error` is all the
scheduling errors, and each is counted again by reason: from the scheduler `poh_timeout`,
`outside_leader_slot_bam` and `container_full_bam`; answered by the client itself, the batch never
handed to the scheduler, `outside_leader_slot_not_active` (its builder is not the active one),
`container_full_not_owned` (the block is not the builder's yet) and `container_full_no_room` (the
scheduler had no room).

A result can be dropped, its batch never answered, in four places, each counted in
`yuca_client-result`: `dropped_outbound`, the scheduler's channel of results to the client
(100 000 results) full or closed, whichever part answered (the scheduler, the receive path refusing
outside the leader slot or with the container full, the parser refusing the batch);
`dropped_unknown`, a batch the client no longer tracks (it came at least 30 s before);
`dropped_stale`, owed to a connection closed since (a reconnect, set-identity, the client
disabled, or its builder set), queued or still to come: a batch is answered only on the connection
it came on; and `dropped_full`, the session's queue of 2048 results full, its stream not taking
them. A result dropped full while the stream is up and its last try found it full closes the
session (`result_dropped` in `yuca_client-disconnect`), which reconnects after the backoff: the
builder stops building, as at any disconnect, instead of building on without the batch's outcome.
A drop with the stream down or closed, and a stale or unknown one, closes nothing. A retired batch
gets no result either (`retired` in `yuca_client-batch`).

## Upgrading and rolling back

An upgrade is a restart on the new binary, as for jito-solana: install it as above and restart
the validator with the same flags. The builder needs no change for a client upgrade unless the
changelog says the protocol changed. A change made with `set-yuca-config` does not survive the
restart, which takes `--yuca-builders` again. While the validator is down a spare can hold the
identity (Moving the identity, above).

To roll back, restart on the previous release's binary with the flags that release ran with.

## Troubleshooting

| What you see | What it means | What to do |
|---|---|---|
| The validator exits at startup with `Yuca conflicts with BAM` or `Yuca conflicts with external scheduler bindings` | `--yuca-builders` with `--bam-url` or `--enable-scheduler-bindings` | Drop the other flag |
| The validator exits at startup with `builder ...: expected host:port`, `cannot resolve it to an IPv4 address`, `is no builder address` or `are the same builder` | A bad `--yuca-builders` value | Fix the address the message names |
| `get-yuca-config` fails with `Yuca is not running: the validator started without --yuca-builders` | Yuca mode is fixed at startup | Restart with the flag |
| `state0=disconnected` or `connecting`; `yuca: disconnected from the primary builder <url>: connect_fail; reconnecting in ...`; `connect_fail` in `yuca_client-disconnect` | Nothing answers at the builder's address | Check the address and port, the builder's firewall (does it let this validator's IP in?) and that the builder runs |
| `yuca: scheduler stream with <url> ended: ... validator is not in the allowlist`; `auth_fail` in `yuca_client-disconnect` | The builder does not list this validator's current identity | Have the builder's operator add the identity |
| `yuca: no BuilderHeartBeat from <url> for 6s` or `GetBuilderConfig to <url> got no answer in 5s` (`silence`, `timeout`) | The builder stopped answering on an open connection | Check the path to the builder (`rtt_smoothed_us` in `yuca_client-session`) and ask its operator |
| `yuca: no builder session in the last 30 seconds`, every 30 s | No session is healthy | Read the disconnect lines before it for the cause |
| `state0=healthy`, `standby0=true`, `active=none`; `yuca: no active builder` | The builder is in standby: it holds the session and does not build | Its operator activates it. With two builders, one should be active |
| `state0=healthy`, `standby0=false`, `active=none`; `yuca: no block builder from the Block Engine: the tip crank cannot run, so no builder takes the block` | The Block Engine has reported no block builder | Check the Block Engine flags and its connection; on a spare just after set-identity it clears within seconds |
| `yuca: the primary builder <url> gave no usable TPU (...)` | The builder's config holds no IPv4 TPU on ports 1 to 65529 | Tell the builder's operator; that builder does not build meanwhile |
| `yuca: both builders say they build; building with the primary`; `both_active` in `yuca_client` | Both builders are active at once | Tell the builders' operator; the primary builds meanwhile |
| `healthy_slot_no_fresh` in `yuca_client-batch` grows | The builder owned the slot and sent nothing by its end | Compare the session's round trip and `slot_first_after_end` with the builder's own metrics; ask its operator |
| `yuca: result dropped with stream active: ...`; `result_dropped` in `yuca_client-disconnect` | The builder is not reading its stream, and 2048 results wait | The session reconnects by itself; ask the builder's operator |
| `set-bam-config` answers `BAM conflicts with Yuca` | BAM is shut out in Yuca mode | Restart without `--yuca-builders` to use BAM |

## Changelog

### v4.5.0-jito+agaveyuca.1 (unreleased)

The first release: the Yuca client on jito-solana `v4.5.0-jito`. The source and the releases are
in `https://github.com/yuca-gg/agaveyuca`: branch `<jito-solana tag>+agaveyuca`, tags
`<jito-solana tag>+agaveyuca.N`.

- The YucaApi protocol over plaintext gRPC, with one or two builders, primary and secondary, and
  standby: `--yuca-builders`, `--yuca-bundle-streams`, `set-yuca-config` and `get-yuca-config`.
  Refused at startup with `--bam-url` or `--enable-scheduler-bindings`.
- The identity signs the builder's challenge under the label `X_OFF_CHAIN_YUCA_V1`: the label with
  its NUL, 20 bytes, then the 46 byte challenge, 66 bytes.
- The leader state under Tower and Alpenglow, with up to 2 s left in the block, so under
  Alpenglow a window's last block can open with more than a second left. Its parent block id is
  the bank's `BlockId`, and its times follow the bank's slot time, so they shrink with 4.5's
  slot-time reduction features once those are active.
- The Block Engine stays connected: its bundles go to the active builder, a v1 transaction up to
  4096 bytes and any other up to 1232; a refused bundle is counted by reason in
  `yuca_client-bundle` (`dropped_packet_count`, `dropped_discarded`, `dropped_oversized`).
- The active builder's TPU is advertised in gossip while it owns the block, the validator's own
  back after a 5 s grace; the builder's shred receivers are added. With the builder's TPU
  advertised, this validator's own TPU packets reach sigverify only while the 5 s grace holds it.
- A builder takes the block only from a leader slot whose bank opens with it active: one that
  becomes active while a leader bank is open, at a set-identity mid-slot included, waits for that
  bank to close (`takeover_deferred` in `yuca_client`).
- A builder whose config gives no usable TPU (not IPv4, port 0 or over 65529, a socket missing)
  never becomes the active builder: the other builder takes the block, or the stock path does.
  No builder does until the Block Engine has reported its block builder: the stock path builds.
- A builder that stops building, by a switch or a hand-back, retires its batches that have not
  started: they never run (`retired` in `yuca_client-batch`).
- Each batch gets at most one result, on the connection it came on. A dropped result is counted
  by where it was dropped (`yuca_client-result`, see Metrics); one dropped because the session's
  queue is full while the builder's stream is up and full closes the session (`result_dropped` in
  `yuca_client-disconnect`), so the builder stops building, as at any disconnect.
- A result's `leader_residence_us` runs until the result is written to the builder's stream: the
  time it waits in the client counts as residence, not as network.
- The Block Engine's fee info refresh (every 10 minutes) makes the scheduler drain its work in
  flight and crank the tip programs again only when the block builder or its commission changed.
- A panic in the client hands the block back to the stock path, and a connection whose task
  panicked is closed and reconnected (`gone` in `yuca_client-disconnect`). In agave-validator
  the panic hook still exits the process on any panic.
- Gossip announces client ID 18, `AgaveYuca`, in place of Jito's `JitoLabs`, and knows 17 as
  `FireYuca`.
- A release carries `agave-validator-linux-amd64` and `agaveyuca_<version>_checksums.txt`.
