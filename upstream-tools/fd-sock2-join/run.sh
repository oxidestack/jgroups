#!/usr/bin/env bash
# FD_SOCK2 in a cluster of jgroups-rs and jgroups-5.3.16.Final nodes, with the transport in the clear and over mTLS
# (the Java nodes' socket factory being the one Keycloak 26.5.3 builds). Three members form a view, one is killed with
# SIGKILL, and the others must install a view of two long before FD_ALL3 (timeout one minute) could see it. Prints how
# long each took from the moment Docker says the container ended. Also the control: without FD_SOCK2 the view of three
# stays. Fails on the first thing that does not happen.
#
# Requires Docker. CASES picks the kills (below), RUNS (default 1) repeats every case; TLS_MODES (default "plain tls") picks the transports. Binaries,
# certificates and results go under WORK (a directory Docker can mount). Containers and the network are named PREFIX-*
# and removed at the end.
set -euo pipefail

here="$(cd "$(dirname "$0")" && pwd)"
repo="$(cd "$here/../.." && pwd)"
WORK="${WORK:-$HOME/.cache/jgroups-fd-sock2-join}"
P="${PREFIX:-jgroups-fd-sock2-join}"
RUNS="${RUNS:-1}"
TLS_MODES="${TLS_MODES:-plain tls}"
# <kind of node 1>,<node 2>,<node 3>:<the node killed>; node 1 is the coordinator and each node watches the next one.
# All-Java for comparison first, then each kind seeing the other die, as a member and as the coordinator. The cases
# with jgroups-rs members under a Java coordinator need discovery to keep the address a response gives for the member it
# describes: taking the sender's instead makes FD_SOCK2 look for a member at the coordinator's address.
CASES="${CASES:-java,java,java:2 java,java,java:1 java,rs,java:2 rs,java,rs:2 java,java,rs:1 rs,rs,java:1}"
MAVEN=maven:3.9-eclipse-temurin-21@sha256:99e61abcff91a9b1333463bd8451fb18495d6eba9250ac66a338b518f8278320
RUST=rust:1.98.0-bookworm
mkdir -p "$WORK/java" "$WORK/bin" "$WORK/target" "$WORK/certs" "$WORK/logs"

cleanup() {
    docker rm -f -v "$P-n1" "$P-n2" "$P-n3" "$P-build" >/dev/null 2>&1 || true
    docker network rm "$P" >/dev/null 2>&1 || true
}
trap cleanup EXIT
cleanup

docker run --rm --name "$P-build" -v "$here:/src:ro" -v "$WORK/java:/out" "$MAVEN" sh /src/build-java.sh
docker run --rm --name "$P-build" -v "$repo:/repo:ro" -v "$WORK/target:/target" -v "$WORK/bin:/out" "$RUST" \
    sh /repo/upstream-tools/fd-sock2-join/build-rs.sh
[ -f "$WORK/certs/java.p12" ] ||
    docker run --rm --name "$P-build" -v "$here:/src:ro" -v "$WORK/certs:/certs" "$MAVEN" sh /src/certs.sh
docker network create "$P" >/dev/null

fail() {
    echo "FAIL: $*" >&2
    for n in n1 n2 n3; do echo "--- $n" >&2; docker logs "$P-$n" 2>&1 | tail -20 >&2 || true; done
    exit 1
}

# start <n1|n2|n3> <java|rs> <initial hosts> <plain|tls> [docker run options]
start() {
    local node=$1 kind=$2 hosts=$3 mode=$4 tls=()
    shift 4
    if [ "$kind" = java ]; then
        [ "$mode" = plain ] || tls=(/c/java.p12 /c/ca.pem)
        docker run -d --name "$P-$node" --hostname "$node" --network "$P" --network-alias "$node" "$@" \
            -v "$WORK/java:/h:ro" -v "$WORK/certs:/c:ro" "$MAVEN" \
            java -cp '/h:/h/*' Node "$hosts" "$node-java" ${tls[@]+"${tls[@]}"} >/dev/null
    else
        [ "$mode" = plain ] || tls=(/c/rs.pem /c/rs.key /c/ca.pem)
        docker run -d --name "$P-$node" --hostname "$node" --network "$P" --network-alias "$node" "$@" \
            -v "$WORK/bin:/h:ro" -v "$WORK/certs:/c:ro" "$RUST" \
            /h/rs-node "$hosts" "$node-rs" ${tls[@]+"${tls[@]}"} >/dev/null
    fi
}

# not grep -q: it stops at the first match, docker logs dies of the closed pipe, and pipefail calls that "not logged"
logged() { docker logs "$P-$1" 2>&1 | grep -E -- "$2" >/dev/null; }

# wait_for <seconds> <command...>
wait_for() {
    local until=$((SECONDS + $1))
    shift
    until "$@"; do
        [ $SECONDS -lt $until ] || return 1
        sleep 0.2
    done
}

# when a node installed a view of two after its view of three, if it did
after() { docker logs "$P-$1" 2>&1 | awk '$1 == "view" && $2 == 3 { full = 1 } full && $1 == "view" && $2 == 2 { print $4; exit }'; }
removed() { [ -n "$(after "$1")" ]; }

# form <plain|tls> <kind1> <kind2> <kind3> [docker run options]: a view of three, each node told those before it
form() {
    local mode=$1 k1=$2 k2=$3 k3=$4
    shift 4
    start n1 "$k1" n1 "$mode" "$@"
    wait_for 60 logged n1 '^view 1 ' || fail "the first node has no view"
    start n2 "$k2" n1 "$mode" "$@"
    wait_for 60 logged n2 '^view 2 ' || fail "the second node did not join"
    start n3 "$k3" n1,n2 "$mode" "$@"
    for n in n1 n2 n3; do
        wait_for 60 logged "$n" '^view 3 ' || fail "$n has no view of three"
    done
    # the ring connects; nobody may be suspected meanwhile
    sleep 3
    for n in n1 n2 n3; do
        ! removed "$n" || fail "$n lost a live member"
    done
}

drop() {
    docker rm -f -v "$P-n1" "$P-n2" "$P-n3" >/dev/null
}

# millis <RFC 3339 time>
millis() { python3 -I -c 'import sys,re,datetime as d; t=re.sub(r"(\.\d{6})\d*","\\1",sys.argv[1]).replace("Z","+00:00"); print(int(d.datetime.fromisoformat(t).timestamp()*1000))' "$1"; }

# kill_one <plain|tls> <run> <kind1> <kind2> <kind3> <victim 1|2|3>
kill_one() {
    local mode=$1 run=$2 victim=$6 name="$1 $3,$4,$5 kill-n$6" survivors=() times=() dead at
    form "$mode" "$3" "$4" "$5"
    for i in 1 2 3; do [ "$i" = "$victim" ] || survivors+=("n$i"); done
    docker kill "$P-n$victim" >/dev/null
    dead=$(millis "$(docker inspect -f '{{.State.FinishedAt}}' "$P-n$victim")")
    for n in "${survivors[@]}"; do
        wait_for 30 removed "$n" || fail "$name: $n still has the dead member after 30 s"
        at=$(after "$n")
        times+=("$((at - dead))")
    done
    echo "$name run $run: view of two after ${times[*]} ms" | tee -a "$WORK/logs/results.txt"
    drop
}

: >"$WORK/logs/results.txt"
for mode in $TLS_MODES; do
    for run in $(seq 1 "$RUNS"); do
        for case in $CASES; do
            IFS=',:' read -r k1 k2 k3 victim <<<"$case"
            kill_one "$mode" "$run" "$k1" "$k2" "$k3" "$victim"
        done
    done
    for kinds in "java rs java" "rs java rs"; do
        # shellcheck disable=SC2086
        form "$mode" $kinds -e NO_FD_SOCK2=1
        docker kill "$P-n2" >/dev/null
        sleep 20
        for n in n1 n3; do
            ! removed "$n" || fail "control $mode $kinds: $n removed the member without FD_SOCK2"
        done
        echo "$mode ${kinds// /,} without FD_SOCK2: still a view of three 20 s after the kill" | tee -a "$WORK/logs/results.txt"
        drop
    done
done
echo PASS
