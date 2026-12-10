# Bring up the validator

Follow these steps in order. [`README.md`](README.md) is the reference
for each piece.

## 1. Check that your validator can connect

There is nothing to sign up for: the builder admits your validator by
itself. Its firewall accepts the client only from the IPv4 address your
validator advertises in gossip ([Requirements](README.md#requirements)).
Check both on the validator's host:

```bash
solana gossip | grep <identity pubkey>   # the address gossip shows for your identity
ip route get <builder IP>                # src: the address the client connects from
```

Behind NAT, the builder sees your public address, which `ip route` does
not show. It must be the gossip address too.

## 2. Download the binary

Download the current release and check its checksum, as in
[`releases.md`](releases.md). Install it as `agave-validator` where your start script takes
it from, and keep the jito-solana binary you run now to
go back to.

## 3. Add the client's flags

Add these two flags to the command line you run jito-solana with today:

```bash
--yuca-builders <builder address>:18200
--yuca-bundle-streams 1
```

`<builder address>` is the address in [Flags](README.md#flags).

Keep your Block Engine and tip flags: the client needs them. Remove
`--bam-url` and `--enable-scheduler-bindings` if you have them: the
validator refuses to start with either.

## 4. Open the network

Open outbound TCP 18200 to the builder, and outbound UDP to the
builder's shred receivers. Nothing new inbound.

## 5. Restart the validator

Run this identity on one machine only. If a spare already runs with it,
move the spare to its own identity first
([Hot spare](README.md#hot-spare)). If you plan a hot spare, point
`--identity` at a link before this restart, as
[Hot spare](README.md#hot-spare) describes, so a later restart comes
back with the identity the machine runs.

Restart with the new binary and flags, outside your leader slots:

```bash
agave-validator --ledger /path/to/ledger exit
```

It waits for a restart window (by default no leader slot in the next
1500 slots, 10 minutes at 400 ms slots, and at most 5% of stake
delinquent), the validator exits, and your service manager starts it
again. If boot stops, the log says why
([Troubleshooting](README.md#troubleshooting)).

## 6. Check the session

As the user that runs the validator:

```bash
agave-validator --ledger /path/to/ledger get-yuca-config
```

`state0` should be `healthy`, `active=0` and `tpu` the builder's. The
full output and the log lines to expect are in
[Check it](README.md#check-it).
