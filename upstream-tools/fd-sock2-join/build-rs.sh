#!/bin/sh
# Runs in the Rust image: builds rs-node from the sources in /repo and leaves the binary in /out. The copy it builds
# from is in the container's own /tmp.
set -eu
cp -r /repo/Cargo.toml /repo/Cargo.lock /repo/src /tmp/
mkdir -p /tmp/upstream-tools/fd-sock2-join
cp -r /repo/upstream-tools/fd-sock2-join/rs-node /tmp/upstream-tools/fd-sock2-join/
CARGO_TARGET_DIR=/target cargo build -q --release --manifest-path /tmp/upstream-tools/fd-sock2-join/rs-node/Cargo.toml
cp /target/release/rs-node /out/
