#!/usr/bin/env bash
# A jgroups-rs node and two jgroups-5.3.16.Final nodes on TCP/TCPPING: one view on all three, multicast and unicast
# between every pair, a clean leave and a kill of each implementation reflected in every remaining view, the Java
# coordinator's kill included. Fails on the first thing that does not happen.
#
# A node's address outlives the node: it runs in the network of a container of its own (PREFIX-<node>-host), so a dial
# to a dead node is refused at once. Were the address gone too, a dial to it would hang for up to sock_conn_timeout, and
# JGroups (TcpServer.handleAccept) turns away a connection from an address it is dialling itself when its own address is
# the higher one. A node restarted meanwhile loses its discovery request that way: it may found a cluster of its own, or
# join while the others know its UUID alone. Java members do that to each other as well, so it says nothing about
# jgroups-rs.
#
# Requires Docker. Works under WORK (a directory Docker can mount); containers and the network are named PREFIX-* and
# removed at the end.
set -euo pipefail

here="$(cd "$(dirname "$0")" && pwd)"
repo="$(cd "$here/../.." && pwd)"
WORK="${WORK:-$HOME/.cache/jgroups-tcp-join}"
P="${PREFIX:-jgroups-tcp-join}"
MAVEN=maven:3.9-eclipse-temurin-21@sha256:99e61abcff91a9b1333463bd8451fb18495d6eba9250ac66a338b518f8278320
RUST=rust:1.99.1-trixie@sha256:8a4e90c7946b74626488b1446f712c0fe0ed1a596cbd3d871684bc9c5433ae07
NODES="java1 rs java2"
mkdir -p "$WORK/java" "$WORK/bin" "$WORK/target" "$WORK/logs"

cleanup() {
    docker rm -f -v "$P-java1" "$P-java2" "$P-rs" "$P-build" >/dev/null 2>&1 || true
    docker rm -f -v "$P-java1-host" "$P-rs-host" "$P-java2-host" >/dev/null 2>&1 || true
    docker network rm "$P" >/dev/null 2>&1 || true
}
trap cleanup EXIT
cleanup

docker run --rm --name "$P-build" -v "$here:/src:ro" -v "$WORK/java:/out" "$MAVEN" bash -euc '
    mkdir /tmp/b && cp /src/pom.xml /src/Node.java /tmp/b/ && cd /tmp/b
    # Maven Central now and then fails to answer, which Maven reports as a missing plugin or artifact. Only such a
    # failure is tried again; -U makes Maven ask again for what it has just failed to get.
    for attempt in 1 2 3; do
        mvn -B -q -U compile dependency:copy-dependencies -DoutputDirectory=/out >/tmp/mvn.log 2>&1 && break
        cat /tmp/mvn.log >&2
        grep -qE "No plugin found for prefix|Could not transfer|Could not resolve|could not be resolved" /tmp/mvn.log ||
            exit 1
        if [ "$attempt" = 3 ]; then
            echo "interop: the download from Maven Central failed 3 times" >&2
            exit 1
        fi
        echo "interop: the download from Maven Central failed (attempt $attempt of 3); again in 20 s" >&2
        sleep 20
    done
    cp target/classes/*.class /out/'
docker run --rm --name "$P-build" -v "$repo:/repo:ro" -v "$WORK/target:/target" -v "$WORK/bin:/out" "$RUST" bash -euc '
    cp -r /repo/Cargo.toml /repo/src /tmp/
    mkdir -p /tmp/upstream-tools/tcp-join && cp -r /repo/upstream-tools/tcp-join/rs-node /tmp/upstream-tools/tcp-join/
    CARGO_TARGET_DIR=/target cargo build -q --release --manifest-path /tmp/upstream-tools/tcp-join/rs-node/Cargo.toml
    cp /target/release/rs-node /out/'

docker network create "$P" >/dev/null
for node in $NODES; do
    docker run -d --init --name "$P-$node-host" --network "$P" --network-alias "$node" "$RUST" sleep infinity >/dev/null
done

fail() {
    echo "FAIL: $*" >&2
    for node in $NODES; do echo "--- $node" >&2; docker logs "$P-$node" 2>&1 | tail -30 >&2 || true; done
    exit 1
}

# wait_for <seconds> <command...>
wait_for() {
    local until=$((SECONDS + $1))
    shift
    until "$@"; do
        [ $SECONDS -lt $until ] || return 1
        sleep 0.2
    done
}

start() { # <node>
    docker rm -f -v "$P-$1" >/dev/null 2>&1 || true
    local args=(-d --name "$P-$1" --network "container:$P-$1-host" -v "$here/stack.xml:/stack.xml:ro")
    if [ "$1" = rs ]; then
        docker run "${args[@]}" -v "$WORK/bin:/h:ro" "$RUST" /h/rs-node /stack.xml join rs >/dev/null
    else
        docker run "${args[@]}" -v "$WORK/java:/h:ro" "$MAVEN" java -cp '/h:/h/*' Node /stack.xml join "$1" >/dev/null
    fi
}

# not grep -q: it stops at the first match, docker logs dies of the closed pipe, and pipefail calls that "not logged"
logged() { docker logs "$P-$1" 2>&1 | grep -- "$2" >/dev/null; }
last_view() { docker logs "$P-$1" 2>&1 | grep '^view ' | tail -1; }
# every member by its name, which a node may print a moment after the view (see Node.java)
view_is() { [ "$(last_view "$1")" = "view $2" ]; }

# views <size> <coordinator> <[members]> <node...>: each node's last view is exactly that one
views() {
    local want="$1 $2 $3" node
    shift 3
    for node in "$@"; do
        wait_for 90 view_is "$node" "$want" || fail "$node: last view is '$(last_view "$node")', not 'view $want'"
    done
}

# joined <node>: its first view had the others in it. One that founds a cluster of its own is merged in later, and the
# view after the merge can be the expected one. (awk reads to the end, see logged)
joined() {
    local first
    first=$(docker logs "$P-$1" 2>&1 | awk '/^view / && !n++')
    [[ "$first" != "view 1 "* ]] || fail "$1 founded a cluster of its own: its first view is '$first'"
}

# got <node> <sender...>: a multicast and a unicast of every sender
got() {
    local node=$1 from kind
    shift
    for from in "$@"; do
        for kind in multicast unicast; do
            wait_for 30 logged "$node" "^got $kind from $from\$" || fail "$node did not get $from's $kind"
        done
    done
}

leave() { # <node>
    docker exec "$P-$1" touch /tmp/leave
    wait_for 30 logged "$1" '^left' || fail "$1 did not leave"
}

start java1
views 1 java1 '[java1]' java1
start rs
views 2 java1 '[java1, rs]' java1 rs
joined rs
start java2
views 3 java1 '[java1, rs, java2]' java1 rs java2
joined java2
got java1 rs java2
got rs java1 java2
got java2 java1 rs
echo "one view of three; multicast and unicast between every pair"

leave java2
views 2 java1 '[java1, rs]' java1 rs
echo "a Java member left"
start java2
views 3 java1 '[java1, rs, java2]' java1 rs java2
joined java2
got java2 java1 rs

leave rs
views 2 java1 '[java1, java2]' java1 java2
echo "the jgroups-rs member left"
start rs
views 3 java1 '[java1, java2, rs]' java1 java2 rs
joined rs
got rs java1 java2

docker kill "$P-rs" >/dev/null
views 2 java1 '[java1, java2]' java1 java2
echo "the jgroups-rs member was killed"
start rs
views 3 java1 '[java1, java2, rs]' java1 java2 rs
joined rs
got rs java1 java2

docker kill "$P-java2" >/dev/null
views 2 java1 '[java1, rs]' java1 rs
echo "a Java member was killed"
start java2
views 3 java1 '[java1, rs, java2]' java1 rs java2
joined java2
got java2 java1 rs

docker kill "$P-java1" >/dev/null
views 2 rs '[rs, java2]' rs java2
echo "the Java coordinator was killed; the jgroups-rs member took over"
start java1
views 3 rs '[rs, java2, java1]' rs java2 java1
joined java1
got java1 rs java2

docker kill "$P-rs" >/dev/null
views 2 java2 '[java2, java1]' java2 java1
echo "the jgroups-rs coordinator was killed"

for node in $NODES; do docker logs "$P-$node" >"$WORK/logs/$node.log" 2>&1 || true; done
echo PASS
