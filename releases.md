# Releases

AgaveYuca has no release yet. The client is on jito-solana
`v4.5.0-jito`, on branch `v4.5.0-jito+agaveyuca`. Until its first
release, `v4.5.0-jito+agaveyuca.1`, build `agave-validator` from the
branch.

## Build from the branch

You need what jito-solana needs to build: rustup and the packages the
branch's `README.md` lists in its first steps. `./cargo` runs cargo with
the Rust version the branch pins.

```bash
git clone --recurse-submodules --branch 'v4.5.0-jito+agaveyuca' \
    https://github.com/yuca-gg/agaveyuca
cd agaveyuca
CARGO_PROFILE_RELEASE_LTO=fat CARGO_PROFILE_RELEASE_CODEGEN_UNITS=1 \
    ./cargo build --release --locked --package agave-validator --bin agave-validator
target/release/agave-validator --version
```

`--version` ends with `client:AgaveYuca`. The build is the one a release
will make: fat LTO, for x86-64-v2, Agave's minimum. It builds
`agave-validator` only: keep the other jito-solana tools you have.

## When there is a release

Releases will be tagged `<jito-solana tag>+agaveyuca.<N>`, on this
repository's
[Releases](https://github.com/yuca-gg/agaveyuca/releases) page. Each will
carry one binary, `agave-validator-linux-amd64` (x86-64-v2, glibc 2.38
or newer), and its checksums file, `agaveyuca_<version>_checksums.txt`.
