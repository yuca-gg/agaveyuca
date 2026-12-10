# AgaveYuca

AgaveYuca is jito-solana with the Yuca leader client. This is how to
run it. In your leader slots a Yuca builder builds the block, and your
validator executes and shreds it. When no builder is active (its session
dropped, or it sent no heartbeat for 6 s), your validator goes back to
its own block production at once.

Your validator keeps a session with two builders, a primary and a
secondary, authenticated with its identity key. While a builder is
active, gossip advertises the builder's TPU as yours, and the bundles
from your Block Engine are forwarded to it.

The current release, `v4.5.0-jito+agaveyuca.1`, is jito-solana
`v4.5.0-jito` with the client, on branch `v4.5.0-jito+agaveyuca` of this
repository: jito-solana's tag plus one commit. Download its binary, or
build it from the tag ([`releases.md`](releases.md)). The build
announces gossip client id 18, `AgaveYuca`, with the client on or off.
That branch has the client's own reference and its changelog, in
`YUCA.md`.

- [`setup.md`](setup.md): first boot, step by step
- [`releases.md`](releases.md): download and verify the binary, or build it

Running Firedancer? See [FireYuca](https://github.com/yuca-gg/fireyuca).

## Requirements

Everything a jito-solana validator needs (see the
[Agave docs](https://docs.anza.xyz/operations/guides/validator-start)),
plus:

- A Block Engine: `--block-engine-url` and the tip flags, as on any
  jito-solana validator. The tip crank needs the block builder your
  Block Engine reports: until it reports one, no Yuca builder takes the
  block and your validator builds its own.
- No BAM: the validator refuses to start with `--bam-url` or
  `--enable-scheduler-bindings`.
- CPU: x86-64-v2, Agave's minimum.
- Network: outbound TCP 18200 to both builders (plaintext gRPC), and
  outbound UDP to the active builder's shred receivers, which the
  builder sends. Nothing new inbound.
- Allowlisting: the builders accept only the identities on their
  list, and open TCP 18200 only to the IPs on it. Before the first boot,
  send the team:
  - your validator identity pubkey;
  - the identity each hot spare runs while it stands by;
  - the public IPv4 address of every machine that will run the client,
    spares included.

## Flags

Add the client's flags to the command line you run jito-solana with
today. The builders, primary first, at the addresses the team sends
you:

```bash
--yuca-builders <primary builder>:18200,<secondary builder>:18200
```

| Flag | Default | What it does |
| --- | --- | --- |
| `--yuca-builders HOST:PORT[,HOST:PORT]` | Not set: the client does not run | Runs the client against one or two builders, primary first. Plaintext gRPC, so no `http://` or `https://`. Names are resolved to IPv4 once, at boot. The same builder twice, by name or by address, is refused |
| `--yuca-bundle-streams 1..4` | `1` | Streams each builder session opens for the forwarded Block Engine bundles. Needs `--yuca-builders` |

## Check it

Run it as the user the validator runs as: it talks to the admin socket
in the ledger directory.

```bash
agave-validator --ledger /path/to/ledger get-yuca-config
```

A working client prints:

```
enabled=true
url0=203.0.113.10:18200
addr0=203.0.113.10:18200
state0=healthy
standby0=false
url1=203.0.113.11:18200
addr1=203.0.113.11:18200
state1=healthy
standby1=true
active=0
tpu=<builder TPU ip:port>
tpu_forwards=<builder TPU forward ip:port>
bundle_streams=1
```

| Field | Meaning |
| --- | --- |
| `enabled` | `false` while `set-yuca-config --disable` holds the client off |
| `url<i>`, `addr<i>` | Builder `i` as given and as resolved. `0` is the primary, `1` the secondary |
| `state<i>` | `disconnected`, `connecting`, `authenticating`, `live` (identity accepted) or `healthy` (live, builder config received). Both should be `healthy` |
| `standby<i>` | `true` when the builder's last heartbeat said standby |
| `active` | The builder that builds your leader slots, or `none` |
| `tpu`, `tpu_forwards` | The TPU gossip advertises: the builder's while it builds and for 5 s after, your own otherwise. `unknown` until startup completes |
| `bundle_streams` | `--yuca-bundle-streams` |

`active=none` with both sessions `healthy` and neither on standby means
the Block Engine has not reported a block builder yet, or the builder
gave no usable TPU ([Troubleshooting](#troubleshooting)).

These log lines mean it works:

```
yuca: the Block Engine reported a block builder
yuca: primary builder 203.0.113.10:18200 live, active
yuca: secondary builder 203.0.113.11:18200 live, standby
yuca: building with the primary builder 203.0.113.10:18200, from the next leader slot
```

Until the Block Engine reports a block builder, the log shows
`yuca: no block builder from the Block Engine: the tip crank cannot run, so no builder takes the block`.
Each leader slot then logs one line:

```
yuca: slot <slot>: <n> builder transactions, the first <us> us from its end
```

From outside, RPC `getClusterNodes` shows your node's `clientId` as
`AgaveYuca` on a node that knows the id, and `Unknown(18)` on others.

## Hot spare

A builder keeps one session per identity and ends the older one, so two
machines running the same identity knock each other off. The machine
giving up the identity always leaves it first.

The spare runs with its own unstaked identity, your vote account's
authorized voter as `--authorized-voter`, and the client enabled. With
its identity and IP on the builders' list, its sessions come up under
that identity and stay up doing nothing. `set-identity` refuses to move
from one staked identity to another, so the spare's own identity must
hold no stake.

Point `--identity` at a link to the identity the machine runs, so a
restart comes back with the same one. `/path/to/identity.json` must be
that link, never a key file: `ln -sf` replaces whatever is there. To
move the identity, outside your leader slots:

```bash
# 1. On the machine giving up the identity: switch to its own identity,
#    and point its link there.
agave-validator --ledger /path/to/ledger set-identity /path/to/own-identity.json
ln -sf /path/to/own-identity.json /path/to/identity.json

# 2. Copy the vote history to the spare, from ledger to ledger.
scp /path/to/ledger/vote_history-<identity pubkey>.bin spare:/path/to/ledger/

# 3. On the spare: take the identity, and point its link there.
agave-validator --ledger /path/to/ledger set-identity /path/to/staked-identity.json
ln -sf /path/to/staked-identity.json /path/to/identity.json
```

Always copy the vote history: it keeps the two machines from voting on
conflicting forks, and `set-identity` refuses without it
(`Unable to load vote history file for identity ...`).

The client reconnects under the new identity at once
(`yuca: identity switched to <pubkey>, reconnecting`). The Block Engine
connection follows a few seconds later. A leader slot that opens before
both are up is built by your validator.

## Turn it off

At runtime, with no restart:

```bash
# close both sessions, take the block back and advertise your own TPU at once
agave-validator --ledger /path/to/ledger set-yuca-config --disable

# connect again
agave-validator --ledger /path/to/ledger set-yuca-config --enable
```

The change lasts until the next restart, which reads `--yuca-builders`
again. To turn the client off for good, remove `--yuca-builders` and
`--yuca-bundle-streams` from the start script and restart outside your
leader slots. To go back to the jito-solana binary you ran before, put
it back the same way.

## Upgrade

An upgrade is a restart on the new binary and the same flags, outside
your leader slots. The changelog in the release branch's `YUCA.md` says
what changed, and whether the builders must change with it.

While the validator is down, a spare can hold the identity.

## Troubleshooting

| Symptom | Cause and fix |
| --- | --- |
| Boot stops: `Yuca conflicts with BAM` | Remove `--bam-url` |
| Boot stops: `Yuca conflicts with external scheduler bindings` | Remove `--enable-scheduler-bindings` |
| Boot stops: `` builder `...`: expected host:port, the builder speaks plaintext gRPC `` | Write each builder as `host:port`, without `http://` or `https://` |
| Boot stops: `cannot resolve it to an IPv4 address`, `are the same builder` or `one or two builders expected` | List one or two different builders as `host:port`, with names that resolve to IPv4 |
| `state` never gets past `connecting`; log `yuca: disconnected from the primary builder ...: silence` or `connect_fail` | TCP 18200 does not get through. Check your outbound firewall and that the team has this machine's IP |
| Log `signature does not verify`, then `yuca: disconnected from the ... builder ...: auth_fail` | The builder does not verify the proof this build signs. Ask the team which build the builders take |
| Log `validator is not in the allowlist`, then `yuca: disconnected from the ... builder ...: auth_fail` | The identity this machine runs is not on the list. Send it to the team. On a spare, it is the spare's own identity |
| Log `replaced by a newer session of this validator`, then `yuca: disconnected from the ... builder ...: stream_end` | Another machine connected with your identity. Run it on one machine only, see [Hot spare](#hot-spare). With `removed from the allowlist` instead, ask the team |
| `active=none`; log `yuca: no block builder from the Block Engine: the tip crank cannot run, so no builder takes the block` | Your Block Engine has not reported a block builder. Check `--block-engine-url` and the Block Engine lines in your log. Your validator builds its own blocks until it does. On a spare, `block engine permission denied. not on leader schedule. ignore if hot-spare.` is expected |
| `active=none`; log `yuca: the primary builder ... gave no usable TPU` | The builder sent a TPU your validator cannot advertise, so it does not build. Tell the team |
| `get-yuca-config` fails: `admin.rpc does not exist` | The validator is not running, or `--ledger` is not its ledger directory |
| `get-yuca-config` or `set-yuca-config` fails: `Yuca is not running: the validator started without --yuca-builders` | Add `--yuca-builders` to the start script and restart |
| `set-bam-config` fails: `BAM conflicts with Yuca` | Expected: the client and BAM do not run together |

## Health

The client writes its datapoints every second, wherever
`SOLANA_METRICS_CONFIG` sends your validator's metrics today.
`yuca_client-session` and `yuca_client-disconnect` carry a `session`
tag, `primary` or `secondary`. On a hot spare whose Block Engine
refuses its identity, `healthy` and `block_owned` stay `false`.

| Datapoint and field | Healthy | Alert when |
| --- | --- | --- |
| `yuca_client` `enabled` | `true` | `false` and you did not run `set-yuca-config --disable` |
| `yuca_client` `healthy` | `true`: a builder is active | `false` for more than a minute while `enabled` is `true` |
| `yuca_client` `block_owned` | `true`: the active builder has the block | `false` for more than a minute while `healthy` is `true` |
| `yuca_client-session` `state`, each `session` | `healthy` | Anything else for more than a minute |
| `yuca_client-disconnect` `auth_fail`, each `session` | `0` | Above `0` |
| `yuca_client-disconnect` `stream_end`, each `session` | `0` | Above `0` |
