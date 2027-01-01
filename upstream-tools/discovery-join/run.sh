#!/usr/bin/env bash
# A jgroups-rs node and jgroups-5.3.16.Final nodes, three members.
#
# dns: they find each other with DNS_PING through the DNS server of a container network, where all are published under
# one name: Java first, jgroups-rs first, and all three at the same moment. One view of three everywhere, and a
# multicast and a unicast between every pair.
#
# lookup: a member known only from the view. With TCPPING, n3 asks the coordinator n1 alone, n1 does not send its
# cache, and there is no MERGE3 to ask every host again, so n2 has no address for n3 until it asks for one: n2's unicast arrives, whoever of n2 and n3 is jgroups-rs,
# and, as the control, when both are JGroups.
#
# joiners: with TCPPING, n2 and n3 ask the coordinator n1 alone and learn of each other's address from it
# (send_cache_on_join): a unicast each way between the two, under a jgroups-rs coordinator and, as the control, a
# JGroups one.
#
# Requires Docker only. Works under WORK (a directory Docker can mount); containers and the network are named PREFIX-*
# and removed at the end. CASES picks the cases.
set -euo pipefail

here="$(cd "$(dirname "$0")" && pwd)"
repo="$(cd "$here/../.." && pwd)"
join="$repo/upstream-tools/tcp-join"
WORK="${WORK:-$HOME/.cache/jgroups-discovery-join}"
P="${PREFIX:-jgroups-discovery-join}"
MAVEN=maven:3.9-eclipse-temurin-21@sha256:99e61abcff91a9b1333463bd8451fb18495d6eba9250ac66a338b518f8278320
RUST=rust:1.99.1-trixie@sha256:8a4e90c7946b74626488b1446f712c0fe0ed1a596cbd3d871684bc9c5433ae07
CASES="${CASES:-dns-java-first dns-rs-first dns-together lookup-java lookup-rs-asks lookup-rs-answers joiners-java joiners-mixed joiners-rs joiners-control}"
mkdir -p "$WORK/java" "$WORK/bin" "$WORK/target" "$WORK/logs" "$WORK/gate"

cleanup() {
    docker rm -f -v "$P-n1" "$P-n2" "$P-n3" "$P-build" >/dev/null 2>&1 || true
    docker network rm "$P" >/dev/null 2>&1 || true
}
trap cleanup EXIT
cleanup

docker run --rm --name "$P-build" -v "$join:/src:ro" -v "$WORK/java:/out" "$MAVEN" bash -euc '
    mkdir /tmp/b && cp /src/pom.xml /src/Node.java /tmp/b/ && cd /tmp/b
    mvn -B -q compile dependency:copy-dependencies -DoutputDirectory=/out >&2
    cp target/classes/*.class /out/'
docker run --rm --name "$P-build" -v "$repo:/repo:ro" -v "$WORK/target:/target" -v "$WORK/bin:/out" "$RUST" bash -euc '
    cp -r /repo/Cargo.toml /repo/src /tmp/
    mkdir -p /tmp/upstream-tools/tcp-join && cp -r /repo/upstream-tools/tcp-join/rs-node /tmp/upstream-tools/tcp-join/
    CARGO_TARGET_DIR=/target cargo build -q --release --manifest-path /tmp/upstream-tools/tcp-join/rs-node/Cargo.toml
    cp /target/release/rs-node /out/'

docker network create "$P" >/dev/null

fail() {
    echo "FAIL: $*" >&2
    for node in n1 n2 n3; do echo "--- $node" >&2; docker logs "$P-$node" 2>&1 | tail -30 >&2 || true; done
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

# start <node> java|rs <config> [<gate the node waits for> [<seconds to wait after it>]]
start() {
    docker rm -f -v "$P-$1" >/dev/null 2>&1 || true
    local args=(-d --name "$P-$1" --network "$P" --network-alias "$1" --network-alias cluster
        -v "$3:/stack.xml:ro" -v "$WORK/gate:/gate:ro")
    local gate="until [ -e /gate/${4:-go} ]; do sleep 0.01; done; sleep ${5:-0}; exec"
    if [ "$2" = rs ]; then
        docker run "${args[@]}" -v "$WORK/bin:/h:ro" "$RUST" sh -c "$gate /h/rs-node /stack.xml join $1" >/dev/null
    else
        docker run "${args[@]}" -v "$WORK/java:/h:ro" "$MAVEN" sh -c "$gate java -cp '/h:/h/*' Node /stack.xml join $1" >/dev/null
    fi
}

# not grep -q: it stops at the first match, docker logs dies of the closed pipe, and pipefail calls that "not logged"
logged() { docker logs "$P-$1" 2>&1 | grep -- "$2" >/dev/null; }
size_of_view() { docker logs "$P-$1" 2>&1 | grep '^view ' | tail -1 | cut -d' ' -f2; }
view_of() { [ "$(size_of_view "$1")" = "$2" ]; }

views() { # <size> <node...>
    local size=$1 node
    shift
    for node in "$@"; do
        wait_for 90 view_of "$node" "$size" || fail "$node: no view of $size"
    done
}

# got <node> <kind> <sender...>
got() {
    local node=$1 kind=$2 from
    shift 2
    for from in "$@"; do
        wait_for 60 logged "$node" "^got $kind from $from\$" || fail "$node did not get $from's $kind"
    done
}

everything_between_all() {
    views 3 n1 n2 n3
    for kind in multicast unicast; do
        got n1 $kind n2 n3
        got n2 $kind n1 n3
        got n3 $kind n1 n2
    done
}

done_with() { # <case>
    for node in n1 n2 n3; do
        docker logs "$P-$node" >"$WORK/logs/$1-$node.log" 2>&1 || true
        docker rm -f -v "$P-$node" >/dev/null 2>&1 || true
    done
    echo "PASS $1"
}

# in_order <case> <kind of n1> <kind of n2> <kind of n3>: each starts once the one before has its view
in_order() {
    touch "$WORK/gate/go"
    local i=1 kind
    for kind in "$2" "$3" "$4"; do
        start "n$i" "$kind" "$here/stack.xml"
        wait_for 90 view_of "n$i" "$i" || fail "$1: n$i has no view of $i"
        i=$((i + 1))
    done
    everything_between_all
    done_with "$1"
}

# together <seconds jgroups-rs waits after the gate opens>: a JVM takes a while to reach its discovery
together() {
    rm -f "$WORK/gate/go"
    start n1 java "$here/stack.xml"
    start n2 rs "$here/stack.xml" go "$1"
    start n3 java "$here/stack.xml"
    touch "$WORK/gate/go"
    everything_between_all
    done_with "dns-together-$1"
}

# lookup <case> <kind of n2> <kind of n3>
lookup() {
    touch "$WORK/gate/go"
    local hosts node
    for node in n1 n2 n3; do
        case $node in n2) hosts=n1,n3 ;; *) hosts=n1 ;; esac
        sed -e "s|<dns.DNS_PING .*/>|<TCPPING initial_hosts=\"$hosts\" port_range=\"0\" send_cache_on_join=\"false\"/>|" -e '/<MERGE3 /d' \
            "$here/stack.xml" >"$WORK/$node.xml"
    done
    # n2 names n3, which has to resolve when n2 reads its configuration
    rm -f "$WORK/gate/n3"
    start n3 "$3" "$WORK/n3.xml" n3
    start n1 java "$WORK/n1.xml"
    wait_for 90 view_of n1 1 || fail "$1: n1 has no view"
    start n2 "$2" "$WORK/n2.xml"
    views 2 n1 n2
    touch "$WORK/gate/n3"
    views 3 n1 n2 n3
    got n3 unicast n2
    got n2 unicast n3
    done_with "$1"
}

# joiners <case> <kind of n1> <kind of n2> <kind of n3>
joiners() {
    touch "$WORK/gate/go"
    sed -e 's|<dns.DNS_PING .*/>|<TCPPING initial_hosts="n1" port_range="0"/>|' -e '/<MERGE3 /d' \
        "$here/stack.xml" >"$WORK/joiners.xml"
    local i=1 kind
    for kind in "$2" "$3" "$4"; do
        start "n$i" "$kind" "$WORK/joiners.xml"
        wait_for 90 view_of "n$i" "$i" || fail "$1: n$i has no view of $i"
        i=$((i + 1))
    done
    views 3 n1 n2 n3
    got n3 unicast n2
    got n2 unicast n3
    done_with "$1"
}

for c in $CASES; do
    case $c in
        dns-java-first) in_order "$c" java rs java ;;
        dns-rs-first) in_order "$c" rs java java ;;
        dns-together) for delay in 0 0.4 0.8 1.2; do together "$delay"; done ;;
        lookup-java) lookup "$c" java java ;;
        lookup-rs-asks) lookup "$c" rs java ;;
        lookup-rs-answers) lookup "$c" java rs ;;
        joiners-java) joiners "$c" rs java java ;;
        joiners-mixed) joiners "$c" rs java rs ;;
        joiners-rs) joiners "$c" rs rs rs ;;
        joiners-control) joiners "$c" java java java ;;
        *) fail "no case $c" ;;
    esac
done
echo PASS
