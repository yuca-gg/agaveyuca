# Releases

Download the current release, `v4.5.1-jito+agaveyuca.1`, from its page:
[releases/v4.5.1-jito+agaveyuca.1](https://github.com/yuca-gg/agaveyuca/releases/tag/v4.5.1-jito%2Bagaveyuca.1).
It was rebuilt on 2026-12-17 under the same tag, last from commit
`fcc96f7`. If you downloaded it earlier, check it against the new
checksums file and download it again if `sha256sum` does not print
`OK`. Releases are tagged `<jito-solana tag>+agaveyuca.<N>`: the jito-solana
release the client is built on, then the client's release on it.

Each release carries one binary, `agave-validator-linux-amd64`, built
for x86-64-v2 and glibc 2.38 or newer (Ubuntu 24.04 or newer; check with
`ldd --version`), and its checksums file:

```bash
BASE=https://github.com/yuca-gg/agaveyuca/releases/download/v4.5.1-jito%2Bagaveyuca.1
curl -fLO "$BASE/agave-validator-linux-amd64"
curl -fLO "$BASE/agaveyuca_4.5.1-jito%2Bagaveyuca.1_checksums.txt"
sha256sum -c --ignore-missing agaveyuca_*_checksums.txt
chmod +x agave-validator-linux-amd64
./agave-validator-linux-amd64 --version
```

`sha256sum` must print `OK`, and `--version` ends with
`client:AgaveYuca)`. The release has `agave-validator` only: keep the
other jito-solana tools you have.

## Build from the tag

You need what jito-solana needs to build: rustup and the packages the
branch's `README.md` lists in its first steps. `./cargo` runs cargo with
the Rust version the branch pins.

```bash
git clone --recurse-submodules --branch 'v4.5.1-jito+agaveyuca.1' \
    https://github.com/yuca-gg/agaveyuca
cd agaveyuca
CARGO_PROFILE_RELEASE_LTO=fat CARGO_PROFILE_RELEASE_CODEGEN_UNITS=1 \
    ./cargo build --release --locked --package agave-validator --bin agave-validator
target/release/agave-validator --version
```

This is the build the release makes: fat LTO, for x86-64-v2.
