# Bring up the validator

Follow these steps in order. [`README.md`](README.md) is the reference
for each piece.

## 1. Send the team your identities and IPs

Send the team:

- your validator identity pubkey;
- the unstaked identity pubkey the machine switches to when it hands the
  validator identity off (and each hot spare's own, if a spare runs the
  client);
- the public IPv4 address of every machine that will run the client.

Then wait for the go-ahead, which comes with the builders' addresses.
Until then the sessions fail with
`auth_fail` (identity not listed) or never get past `connecting` (IP not
listed).

## 2. Build the binary

There is no release yet. Build `agave-validator` from the branch, as in
[`releases.md`](releases.md). Install it where your start script takes
`agave-validator` from, and keep the jito-solana binary you run now to
go back to.

## 3. Add the client's flags

Add these two flags to the command line you run jito-solana with today:

```bash
--yuca-builders <primary builder>:18200,<secondary builder>:18200
--yuca-bundle-streams 1
```

Keep your Block Engine and tip flags: the client needs them. Remove
`--bam-url` and `--enable-scheduler-bindings` if you have them: the
validator refuses to start with either.

## 4. Open the network

Open outbound TCP 18200 to both builders, and outbound UDP to the
builder's shred receivers. Nothing new inbound.

## 5. Restart the validator

Run this identity on one machine only. If a spare already runs with it,
move the spare to its own identity first
([Hot spare](README.md#hot-spare)).

Restart with the new binary and flags, outside your leader slots:

```bash
agave-validator --ledger /path/to/ledger exit
```

It waits for a restart window (no leader slot in the next 10 minutes by
default), the validator exits, and your service manager starts it again.
If boot stops, the log says why
([Troubleshooting](README.md#troubleshooting)).

## 6. Check the sessions

As the user that runs the validator:

```bash
agave-validator --ledger /path/to/ledger get-yuca-config
```

Both `state0` and `state1` should be `healthy`, `active=0` and `tpu` the
builder's. The full output and the log lines to expect are in
[Check it](README.md#check-it).
