# AgaveYuca

AgaveYuca is jito-solana with the Yuca leader client. This is how to
run it. In your leader slots a Yuca builder builds the block, and your
validator executes and shreds it. When the builder is not active (its
session dropped, or it sent no heartbeat for 6 s), your validator goes
back to its own block production at once. When the builder sends nothing
for one of your leader slots 40 ms after the slot opens, your validator
builds that slot and the rest of the leader window itself.

Your validator keeps a session with the builder, authenticated with its
identity key. While the builder is active, gossip advertises the
builder's TPU as yours, and the bundles from your Block Engine are
forwarded to it. From 20 slots before each of your leader windows to
its end, the transactions your validator receives on its own (from the
Block Engine outside bundles, and on its own TPU), up to 4096 bytes, go
to the builder too.

The current release, `v4.5.1-jito+agaveyuca.1`, is jito-solana
`v4.5.1-jito` with the client, on branch `v4.5.1-jito+agaveyuca` of this
repository: jito-solana's tag plus one commit. Download its binary, or
build it from the tag ([`releases.md`](releases.md)). The build
announces gossip client id 18, `AgaveYuca`, with the client on or off.
That branch has the client's own reference and its changelog, in
`YUCA.md`.

- [`setup.md`](setup.md): first boot, step by step
- [`releases.md`](releases.md): download and verify the binary, or build it

Running Firedancer? See [FireYuca](https://github.com/yuca-gg/fireyuca).

Questions, or a problem only the builder side can fix: write to
[contact@yuca.gg](mailto:contact@yuca.gg).

## Requirements

Everything a jito-solana validator needs (see the
[Agave docs](https://docs.anza.xyz/operations/guides/validator-start)),
plus:

- A Block Engine: `--block-engine-url` and the tip flags, as on any
  jito-solana validator. The tip crank needs the block builder your
  Block Engine reports: until it reports one, the builder does not take
  the block and your validator builds its own.
- No BAM: the validator refuses to start with `--bam-url` or
  `--enable-scheduler-bindings`.
- CPU: the binary is built for x86-64-v2; the host must still meet
  Agave's hardware requirements (AVX2 and SHA extensions).
- Network: outbound TCP 18200 to the builder (plaintext gRPC), and
  outbound UDP to the builder's shred receivers, which the builder
  sends. Nothing new inbound.
- Access: any validator can connect, with nothing to sign up for. The
  builder admits validators by itself and refreshes who it admits about
  every minute. Its firewall accepts TCP 18200 only from the IPv4
  address each admitted validator advertises in gossip, so the client
  must connect from your validator's gossip address. A connection from
  any other address, or over IPv6, gets no answer.
- Sessions: the builder holds at most 64 at once. When all are taken it
  refuses your validator with `RESOURCE_EXHAUSTED` (`every session slot
  is taken`), and the client tries again within a second until a
  session ends. Your validator builds its own blocks until then.

## Flags

Add the client's flags to the command line you run jito-solana with
today. The builder:

```bash
--yuca-builders 104.204.141.147:18200
```

That is the builder in Frankfurt. The builder accepts a connection only
from your validator's IPv4 gossip address.

| Flag | Default | What it does |
| --- | --- | --- |
| `--yuca-builders HOST:PORT` | Not set: the client does not run | Runs the client against the builder. Plaintext gRPC, so no `http://` or `https://`. A name is resolved to IPv4 once, at boot |
| `--yuca-bundle-streams 1..4` | `4` | Streams the builder session opens for the forwarded Block Engine bundles and transactions. Needs `--yuca-builders` |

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
active=0
tpu=<builder TPU ip:port>
tpu_forwards=<builder TPU forward ip:port>
bundle_streams=4
```

| Field | Meaning |
| --- | --- |
| `enabled` | `false` while `set-yuca-config --disable` holds the client off |
| `url0`, `addr0` | The builder as given and as resolved |
| `state0` | `disconnected`, `connecting`, `authenticating`, `live` (identity accepted) or `healthy` (live, builder config received). It should be `healthy` |
| `standby0` | `true` when the builder's last heartbeat said standby |
| `active` | `0` while the builder is active and builds your leader slots, `none` otherwise |
| `tpu`, `tpu_forwards` | The TPU gossip advertises: the builder's while it builds and for 5 s after, your own otherwise. `unknown` until startup completes |
| `bundle_streams` | `--yuca-bundle-streams` |

`active=none` with `state0=healthy` and `standby0=false` means
the Block Engine has not reported a block builder yet, or the builder
gave no usable TPU ([Troubleshooting](#troubleshooting)).

These log lines mean it works:

```
yuca: the Block Engine reported a block builder
yuca: primary builder 203.0.113.10:18200 live, active
yuca: building with the primary builder 203.0.113.10:18200, from the next leader slot
```

Until the Block Engine reports a block builder, the log shows
`yuca: no block builder from the Block Engine: the tip crank cannot run, so no builder takes the block`.
Once the builder is active, each leader slot logs one line:

```
yuca: slot <slot>: <n> builder transactions, the first <us> us from its end
```

From outside, RPC `getClusterNodes` shows your node's `clientId` as
`AgaveYuca` on a node that knows the id, and `Unknown(18)` on others.

## Hot spare

The builder keeps one session per identity and ends the older one, so
two machines running the same identity knock each other off. The
machine giving up the identity always leaves it first.

The spare runs with its own unstaked identity, your vote account's
authorized voter as `--authorized-voter`, and the client enabled.
`set-identity` refuses to move from one staked identity to another, so
the spare's own identity must hold no stake. The builder does not admit
that identity, so its firewall drops the spare's connection. Until the
spare takes your identity, `state0` never gets past `connecting`, and
the log shows this every 6 to 7 s:

```
yuca: disconnected from the primary builder <builder>:18200: silence; reconnecting in <t>
```

Leave the spare out of the session alerts in [Health](#health). It
cannot test its path to the builder before the switch: check instead
that its outbound firewall lets TCP 18200 out, and that it connects
from the address it will advertise in gossip.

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
connection follows within about 5 s. The builder lets the spare in once
it sees your identity at the spare's gossip address, about one to two
minutes after the switch. A leader slot that opens before both are up
is built by your validator. To have the builder build your next leader
slot, switch a few minutes before it.

After the switch, run `get-yuca-config` on the machine that took the
identity. `active` stays `none` until its Block Engine connection
reports a block builder.

## Turn it off

At runtime, with no restart:

```bash
# close the session, take the block back and advertise your own TPU at once
agave-validator --ledger /path/to/ledger set-yuca-config --disable

# connect again
agave-validator --ledger /path/to/ledger set-yuca-config --enable
```

The change lasts until the next restart, which reads `--yuca-builders`
again. To turn the client off for good, remove `--yuca-builders` (and
`--yuca-bundle-streams`, if you set it) from the start script and restart
outside your leader slots. To go back to the jito-solana binary you ran before, put
it back the same way.

## Upgrade

An upgrade is a restart on the new binary and the same flags, outside
your leader slots. The changelog in the release branch's `YUCA.md` says
what changed, and whether the builder must change with it.

While the validator is down, a spare can hold the identity.

## Troubleshooting

| Symptom | Cause and fix |
| --- | --- |
| Boot stops: `Yuca conflicts with BAM` | Remove `--bam-url` |
| Boot stops: `Yuca conflicts with external scheduler bindings` | Remove `--enable-scheduler-bindings` |
| Boot stops: `` builder `...`: expected host:port, the builder speaks plaintext gRPC `` | Write the builder as `host:port`, without `http://` or `https://` |
| Boot stops: `cannot resolve it to an IPv4 address` or `one or two builders expected` | List the builder as `host:port`, with a name that resolves to IPv4 |
| `state0` never gets past `connecting`; log `yuca: disconnected from the primary builder ...: silence` | The builder's firewall drops your connection, or TCP 18200 does not get out. The firewall drops a connection from any address other than your validator's gossip address, and from a validator the builder does not admit. Check that the client connects from your gossip address, and your outbound firewall. Expected on a spare until it takes your identity, and for a minute or two after the switch ([Hot spare](#hot-spare)). If all of that checks out, the builder may be down: write to contact@yuca.gg |
| `state0` never gets past `connecting`; log `yuca: connect to ... failed`, then `yuca: disconnected from the primary builder ...: connect_fail` | Something refused the connection: your own outbound firewall, or the builder's host with nothing listening on 18200. Check `--yuca-builders` and your firewall. If both are right, write to contact@yuca.gg |
| Log `signature does not verify`, then `yuca: disconnected from the ... builder ...: auth_fail` | The builder does not verify the proof this build signs. Write to contact@yuca.gg to ask which release the builder accepts |
| Log `every session slot is taken`, then `yuca: disconnected from the ... builder ...: auth_fail` | The builder holds its 64 sessions. The client tries again within a second and gets in once a session ends. Your validator builds its own blocks until then |
| Log `validator is not in the allowlist`, then `yuca: disconnected from the ... builder ...: auth_fail` | This machine connects from an address the builder lets in, under an identity the builder does not admit. Expected on a machine that just gave up your identity: gossip still shows your identity at its address until the builder's next refresh, within a minute or two, and its connection is dropped after that. If your validator is newly admitted, this clears within a minute or two |
| Log `removed from the allowlist`, then `yuca: disconnected from the ... builder ...: stream_end` | The builder no longer admits your identity. The firewall drops your reconnects after that |
| Log `replaced by a newer session of this validator`, then `yuca: disconnected from the ... builder ...: stream_end` | Another machine connected with your identity. Run it on one machine only, see [Hot spare](#hot-spare) |
| `active=none`; log `yuca: no block builder from the Block Engine: the tip crank cannot run, so no builder takes the block` | Your Block Engine has not reported a block builder. Check `--block-engine-url` and the Block Engine lines in your log. Your validator builds its own blocks until it does. On a spare, `block engine permission denied. not on leader schedule. ignore if hot-spare.` is expected |
| `active=none`; log `yuca: the primary builder ... gave no usable TPU` | The builder sent a TPU your validator cannot advertise, so it does not build. Write to contact@yuca.gg |
| `get-yuca-config` fails: `admin.rpc does not exist` | The validator is not running, or `--ledger` is not its ledger directory |
| `get-yuca-config` or `set-yuca-config` fails: `Yuca is not running: the validator started without --yuca-builders` | Add `--yuca-builders` to the start script and restart |
| `set-bam-config` fails: `BAM conflicts with Yuca` | Expected: the client and BAM do not run together |

## Health

The client writes its datapoints every second, wherever
`SOLANA_METRICS_CONFIG` sends your validator's metrics today. Counter
fields are counts over the last second, not running totals: sum them
over time in your dashboard. `yuca_client-session` and
`yuca_client-disconnect` carry a `session` tag, `primary` for the
builder. On a hot spare whose Block Engine refuses its identity,
`healthy` and `block_owned` stay `false`.

| Datapoint and field | Healthy | Alert when |
| --- | --- | --- |
| `yuca_client` `enabled` | `true` | `false` and you did not run `set-yuca-config --disable` |
| `yuca_client` `healthy` | `true`: the builder is active | `false` for more than a minute while `enabled` is `true` |
| `yuca_client` `block_owned` | `true`: the active builder has the block | `false` for more than a minute while `healthy` is `true` |
| `yuca_client-session` `state` | `healthy` | Anything else for more than a minute |
| `yuca_client-disconnect` `auth_fail` | `0` | Above `0` |
| `yuca_client-disconnect` `stream_end` | `0` | Above `0` |
