#!/usr/bin/env bash
# Regenerates tests/vectors/mixed_cluster_frames.vectors: runs two-node clusters (a pair of jgroups-5.3.16.Final
# nodes, then one of them with a jgroups-rs node, in both join orders), captures what each node sends and fails
# unless each node received the other's messages. Requires Docker and python3. Addresses, ports and UUIDs differ from run to run, so
# the file is not reproduced byte for byte.
#
# Usage: ./capture.sh [work-directory]   (node logs and pcaps stay there)
set -euo pipefail

HERE="$(cd "$(dirname "$0")" && pwd)"
ROOT="$(cd "$HERE/../../.." && pwd)"
OUT="$ROOT/tests/vectors/mixed_cluster_frames.vectors"
WORK="${1:-$(mktemp -d)}"
PREFIX="jgroups-capture-$$"
MAVEN=maven:3.9-eclipse-temurin-21@sha256:99e61abcff91a9b1333463bd8451fb18495d6eba9250ac66a338b518f8278320
RUST=rust:1.98.0-bookworm
TCPDUMP=alpine:3.23
# the Rust node's build directory: set CAPTURE_TARGET_DIR to keep it between runs
TARGET="${CAPTURE_TARGET_DIR:-$WORK/target}"
mkdir -p "$WORK/java" "$TARGET"

cleanup() {
    docker rm -f -v "$PREFIX-node1" "$PREFIX-node2" "$PREFIX-tap1" >/dev/null 2>&1 || true
    docker network rm "$PREFIX" >/dev/null 2>&1 || true
}
trap cleanup EXIT

echo "building the Java node"
docker run --rm --name "$PREFIX-javac" -v "$HERE/..:/harness:ro" -v "$WORK/java:/out" "$MAVEN" bash -euc '
    cp -r /harness/pom.xml /harness/src /harness/capture/Node.java /tmp/
    cd /tmp
    mvn -B -q compile dependency:copy-dependencies -DoutputDirectory=/out >&2
    javac -d /out -cp "/out/*" Node.java'
echo "building the jgroups-rs node"
docker run --rm --name "$PREFIX-cargo" -v "$ROOT:/repo:ro" -v "$TARGET:/target" "$RUST" bash -euc '
    cp -r /repo /tmp/repo 2>/dev/null
    rm -rf /tmp/repo/upstream
    CARGO_TARGET_DIR=/target cargo build -q --release --manifest-path /tmp/repo/upstream-tools/vector-harness/capture/rs-node/Cargo.toml'

# node KIND NAME ROLE [rpc]
node() {
    local kind=$1 name=$2
    shift 2
    if [ "$kind" = java ]; then
        docker create --name "$PREFIX-$name" --network "$PREFIX" --network-alias "jg-$name" \
            -v "$HERE:/capture:ro" -v "$WORK/java:/out:ro" "$MAVEN" java -cp "/out:/out/*" Node "$@" >/dev/null
    else
        docker create --name "$PREFIX-$name" --network "$PREFIX" --network-alias "jg-$name" \
            -v "$HERE:/capture:ro" -v "$TARGET:/target:ro" "$RUST" /target/release/rs-node "$@" >/dev/null
    fi
}

# run NAME KIND1 SENDER1 KIND2 SENDER2 [rpc]
run() {
    local name=$1 kind1=$2 sender1=$3 kind2=$4 sender2=$5 rpc=${6:-}
    cleanup
    docker network create "$PREFIX" >/dev/null
    node "$kind1" node1 first $rpc
    node "$kind2" node2 second $rpc
    # the tap shares node1's network namespace, which exists only once node1 runs: the node waits for nobody,
    # so what it sends before the tap listens goes nowhere (node2 is not up yet)
    docker start "$PREFIX-node1" >/dev/null
    docker run -d --name "$PREFIX-tap1" --network "container:$PREFIX-node1" -v "$WORK:/work" "$TCPDUMP" \
        sh -c "apk add -q tcpdump && exec tcpdump -i eth0 -s 0 -U -w /work/$name.pcap tcp port 7800" >/dev/null
    for _ in $(seq 100); do
        docker logs "$PREFIX-tap1" 2>&1 | grep -q 'listening on' && break
        sleep 0.2
    done
    docker logs "$PREFIX-tap1" 2>&1 | grep -q 'listening on'
    local ip1 ip2
    ip1=$(docker inspect -f '{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}' "$PREFIX-node1")
    docker start "$PREFIX-node2" >/dev/null
    ip2=$(docker inspect -f '{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}' "$PREFIX-node2")
    docker wait "$PREFIX-node2" >/dev/null
    docker logs "$PREFIX-node1" >"$WORK/$name.node1.log" 2>&1 || true
    docker wait "$PREFIX-node1" >/dev/null 2>&1 || true
    docker logs "$PREFIX-node1" >"$WORK/$name.node1.log" 2>&1
    docker logs "$PREFIX-node2" >"$WORK/$name.node2.log" 2>&1
    docker stop "$PREFIX-tap1" >/dev/null
    for n in 1 2; do
        # 20 multicasts, the fragmented one and the unicast
        received=$(sed -n 's/^RECEIVED \([0-9]*\) .*/\1/p' "$WORK/$name.node$n.log")
        echo "$name: node$n received ${received:-nothing}"
        [ "${received:-0}" -ge 22 ]
    done
    python3 -I "$HERE/extract.py" "$name" "$WORK/$name.pcap" "$ip1=$sender1" "$ip2=$sender2" >>"$WORK/frames"
}

: >"$WORK/frames"
run java-pair java java1 java java2 rpc
run java-first java java rs rs
run rs-first rs rs java java
cp "$WORK/frames" "$OUT"
echo "wrote $OUT (logs and pcaps in $WORK)"
