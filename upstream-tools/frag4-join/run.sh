#!/usr/bin/env bash
# A jgroups-rs node and a jgroups-5.3.16.Final node in one cluster over TCP with RED and FRAG4 (stack.xml). Each sends
# the other 1 MB messages and objects of several fragments, multicast and unicast, and 200 messages of three fragments.
# The jgroups-rs node runs a second time with a RED that drops whatever finds another message in its queue, so that
# what arrives has been retransmitted. Both join orders. Fails on the first thing that does not happen.
#
# Requires Docker. Works under WORK (a directory Docker can mount); containers and the network are named PREFIX-* and
# removed at the end.
set -euo pipefail

here="$(cd "$(dirname "$0")" && pwd)"
repo="$(cd "$here/../.." && pwd)"
WORK="${WORK:-$HOME/.cache/jgroups-frag4-join}"
P="${PREFIX:-jgroups-frag4}"
MAVEN=maven:3.9-eclipse-temurin-21@sha256:99e61abcff91a9b1333463bd8451fb18495d6eba9250ac66a338b518f8278320
RUST=rust:1.98.0-bookworm
mkdir -p "$WORK/java" "$WORK/bin" "$WORK/target" "$WORK/logs"

cleanup() {
    docker rm -f -v "$P-java" "$P-rs" >/dev/null 2>&1 || true
    docker network rm "$P" >/dev/null 2>&1 || true
}
trap cleanup EXIT
cleanup

docker run --rm --name "$P-build" -v "$here:/src:ro" -v "$repo/upstream-tools/vector-harness/pom.xml:/pom.xml:ro" \
    -v "$WORK/java:/out" "$MAVEN" bash -euc '
    mkdir /tmp/b && cp /pom.xml /src/Node.java /tmp/b/ && cd /tmp/b
    mvn -B -q dependency:copy-dependencies -DoutputDirectory=/out >&2
    javac -cp "/out/*" -d /out Node.java'
docker run --rm --name "$P-build" -v "$repo:/repo:ro" -v "$WORK/target:/target" -v "$WORK/bin:/out" "$RUST" bash -euc '
    mkdir -p /tmp/r/upstream-tools/frag4-join
    cp -r /repo/Cargo.toml /repo/Cargo.lock /repo/src /repo/tests /tmp/r/
    cp -r /repo/upstream-tools/frag4-join/rs-node /tmp/r/upstream-tools/frag4-join/
    CARGO_TARGET_DIR=/target cargo build -q --release --manifest-path /tmp/r/upstream-tools/frag4-join/rs-node/Cargo.toml
    cp /target/release/rs-node /out/'

cp "$here/stack.xml" "$WORK/stack.xml"
sed 's|<RED/>|<RED max_threshold="0.0001" min_threshold="0" weight_factor="0"/>|' "$here/stack.xml" >"$WORK/stack-drop.xml"
docker network create "$P" >/dev/null

fail() {
    echo "FAIL: $*" >&2
    for node in java rs; do echo "--- $node" >&2; docker logs "$P-$node" 2>&1 | tail -30 >&2 || true; done
    exit 1
}

# wait_for <seconds> <command...>
wait_for() {
    local until=$((SECONDS + $1))
    shift
    until "$@"; do
        [ $SECONDS -lt $until ] || return 1
        sleep 0.5
    done
}

logs() { docker logs "$P-$1" 2>&1; }
logged() { grep -q -- "$2" <<<"$(logs "$1")"; }
count() { grep -c -- "^$2\$" <<<"$(logs "$1")" || true; }
got_is() { [ "$(count "$1" "$2")" = "$3" ]; }

start() { # java|rs <rs stack>
    if [ "$1" = java ]; then
        docker run -d --name "$P-java" --network "$P" --network-alias java -v "$WORK/java:/h:ro" -v "$WORK/stack.xml:/stack.xml:ro" \
            "$MAVEN" java -cp '/h:/h/*' Node /stack.xml >/dev/null
    else
        docker run -d --name "$P-rs" --network "$P" --network-alias rs -v "$WORK/bin:/h:ro" -v "$WORK/$2:/stack.xml:ro" \
            "$RUST" /h/rs-node /stack.xml >/dev/null
    fi
}

# run <name> <first> <second> <rs stack>
run() {
    docker rm -f "$P-java" "$P-rs" >/dev/null 2>&1 || true
    start "$2" "$4"
    wait_for 30 logged "$2" '^view 1' || fail "$1: no first view"
    start "$3" "$4"
    for node in java rs; do
        wait_for 60 logged "$node" '^view 2' || fail "$1: $node has no view of two"
    done
    for node in java rs; do
        wait_for 120 got_is "$node" 'got unicast bytes 1000000 ok' 1 || fail "$1: $node lacks the large unicast"
        wait_for 120 got_is "$node" 'got multicast bytes 1000000 ok' 1 || fail "$1: $node lacks the large multicast"
        wait_for 120 got_is "$node" 'got unicast object 3000 ok' 1 || fail "$1: $node lacks the unicast object"
        wait_for 120 got_is "$node" 'got multicast object 3000 ok' 1 || fail "$1: $node lacks the multicast object"
        wait_for 180 got_is "$node" 'got multicast bytes 150000 ok' 200 || fail "$1: $node has $(count "$node" 'got multicast bytes 150000 ok') of 200"
        ! logged "$node" ' BAD' || fail "$1: $node got a message that is not what was sent"
    done
    echo "$1: both ways: 1 MB unicast and multicast, objects unicast and multicast, 200 of 150000 bytes"
    for node in java rs; do
        docker exec "$P-$node" touch /tmp/report
        wait_for 20 logged "$node" '^report ' || fail "$1: no report of $node"
        echo "$1: $node $(grep '^sent ' <<<"$(logs "$node")"); $(grep '^report ' <<<"$(logs "$node")")"
    done
    for node in java rs; do docker logs "$P-$node" >"$WORK/logs/$1-$node.log" 2>&1; done
}

run java-first java rs stack.xml
run rs-first rs java stack.xml
run java-first-dropping java rs stack-drop.xml
grep -q '^sent .* dropped=0 ' "$WORK/logs/java-first-dropping-rs.log" && fail "java-first-dropping: RED dropped nothing"
run rs-first-dropping rs java stack-drop.xml
echo PASS
