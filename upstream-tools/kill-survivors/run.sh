#!/usr/bin/env bash
# Three members of jgroups-rs and jgroups-5.3.16.Final in a view, all sending to all; the third is killed, KILLS times,
# and started again in between. For each kill: the longest time either survivor went without a new message of the other,
# and the smallest view one of them installed. Fails when a survivor dropped the other (a view of one), unless both are
# JGroups or the one dropped is, and its own log shows that its sender was stalled (gaps.py), or, with MAX_GAP set, when
# a gap is longer than that many milliseconds. The case of JGroups alone shows how often JGroups drops its own.
#
# Requires Docker and python3. CASES is the kinds of the three, the first the coordinator. Logs go under WORK (a
# directory Docker can mount); containers and the network are named PREFIX-* and removed at the end.
set -euo pipefail

here="$(cd "$(dirname "$0")" && pwd)"
repo="$(cd "$here/../.." && pwd)"
WORK="${WORK:-$HOME/.cache/jgroups-kill-survivors}"
P="${PREFIX:-jgroups-kill-survivors}"
KILLS="${KILLS:-10}"
CASES="${CASES:-rs,java,java java,rs,rs java,java,java}"
MAX_GAP="${MAX_GAP:-}"
MAVEN=maven:3.9-eclipse-temurin-21@sha256:99e61abcff91a9b1333463bd8451fb18495d6eba9250ac66a338b518f8278320
RUST=rust:1.99.1-trixie@sha256:8a4e90c7946b74626488b1446f712c0fe0ed1a596cbd3d871684bc9c5433ae07
mkdir -p "$WORK/java" "$WORK/bin" "$WORK/target" "$WORK/logs"

cleanup() {
    docker rm -f -v "$P-n1" "$P-n2" "$P-n3" "$P-build" >/dev/null 2>&1 || true
    docker network rm "$P" >/dev/null 2>&1 || true
}
trap cleanup EXIT
cleanup

docker run --rm --name "$P-build" -v "$here:/src:ro" -v "$WORK/java:/out" "$MAVEN" bash -euc '
    mkdir /tmp/b && cp /src/pom.xml /src/Node.java /tmp/b/ && cd /tmp/b
    mvn -B -q compile dependency:copy-dependencies -DoutputDirectory=/out >&2
    cp target/classes/*.class /out/'
docker run --rm --name "$P-build" -v "$repo:/repo:ro" -v "$WORK/target:/target" -v "$WORK/bin:/out" "$RUST" bash -euc '
    cp -r /repo/Cargo.toml /repo/src /tmp/
    mkdir -p /tmp/upstream-tools/kill-survivors && cp -r /repo/upstream-tools/kill-survivors/rs-node /tmp/upstream-tools/kill-survivors/
    CARGO_TARGET_DIR=/target cargo build -q --release --manifest-path /tmp/upstream-tools/kill-survivors/rs-node/Cargo.toml
    cp /target/release/rs-node /out/'

cp "$here/stack.xml" "$WORK/stack.xml"
if [ -n "${SOCK_CONN_TIMEOUT:-}" ]; then
    sed -i.bak "s|<TCP |<TCP sock_conn_timeout=\"$SOCK_CONN_TIMEOUT\" |" "$WORK/stack.xml"
fi
if [ -n "${CONN_CLOSE_TIMEOUT:-}" ]; then
    sed -i.bak "s|<UNICAST3/>|<UNICAST3 conn_close_timeout=\"$CONN_CLOSE_TIMEOUT\"/>|" "$WORK/stack.xml"
fi
docker network create "$P" >/dev/null

fail() {
    echo "FAIL: $*" >&2
    for n in n1 n2 n3; do echo "--- $n" >&2; docker logs "$P-$n" 2>&1 | grep -v ' got ' | tail -30 >&2 || true; done
    exit 1
}

start() { # <node> java|rs
    docker rm -f -v "$P-$1" >/dev/null 2>&1 || true
    local args=(-d --name "$P-$1" --hostname "$1" --network "$P" --network-alias "$1" -v "$WORK/stack.xml:/stack.xml:ro")
    if [ "$2" = rs ]; then
        docker run "${args[@]}" -v "$WORK/bin:/h:ro" "$RUST" /h/rs-node /stack.xml kill "$1" >/dev/null
    else
        docker run "${args[@]}" -v "$WORK/java:/h:ro" "$MAVEN" java -cp '/h:/h/*' Node /stack.xml kill "$1" >/dev/null
    fi
}

last_view() { docker logs "$P-$1" 2>&1 | awk '$2 == "view" { size = $3 } END { print size }'; }
view_is() { [ "$(last_view "$1")" = "$2" ]; }

# wait_for <seconds> <command...>
wait_for() {
    local until=$((SECONDS + $1))
    shift
    until "$@"; do
        [ $SECONDS -lt $until ] || return 1
        sleep 0.2
    done
}

millis() { python3 -I -c 'import time; print(int(time.time() * 1000))'; }

: >"$WORK/logs/results.txt"
bad=0
for c in $CASES; do
    IFS=, read -r k1 k2 k3 <<<"$c"
    docker rm -f -v "$P-n1" "$P-n2" "$P-n3" >/dev/null 2>&1 || true
    start n1 "$k1"
    wait_for 60 view_is n1 1 || fail "$c: n1 has no view"
    start n2 "$k2"
    wait_for 60 view_is n2 2 || fail "$c: n2 did not join"
    start n3 "$k3"
    alone=0
    for kill in $(seq 1 "$KILLS"); do
        for n in n1 n2 n3; do
            wait_for 90 view_is "$n" 3 || fail "$c kill $kill: $n has no view of three"
        done
        sleep 4
        # the clock of the containers, which the logs are in
        at=$(docker exec "$P-n1" date +%s%3N)
        docker kill "$P-n3" >/dev/null
        sleep 6
        # where a Java survivor's sender is meanwhile
        if [ "$k1" = java ]; then docker exec "$P-n1" jstack 1 >"$WORK/logs/$c-$kill-n1.jstack" 2>&1 || true; fi
        if [ "$k2" = java ]; then docker exec "$P-n2" jstack 1 >"$WORK/logs/$c-$kill-n2.jstack" 2>&1 || true; fi
        sleep 10
        for n in n1 n2; do docker logs "$P-$n" >"$WORK/logs/$c-$kill-$n.log" 2>&1; done
        docker logs "$P-n3" >"$WORK/logs/$c-$kill-n3.log" 2>&1
        line=$(python3 -I "$here/gaps.py" "$at" n1 "$k1" "$WORK/logs/$c-$kill-n1.log" n2 "$k2" "$WORK/logs/$c-$kill-n2.log")
        echo "$c kill $kill at $at: $line" | tee -a "$WORK/logs/results.txt"
        read -r _ gap _ smallest _ cause _ <<<"$line"
        [ "$smallest" -ge 2 ] || alone=$((alone + 1))
        if [ "${cause%;}" = unexplained ] || { [ -n "$MAX_GAP" ] && [ "$gap" -gt "$MAX_GAP" ]; }; then
            bad=$((bad + 1))
        fi
        start n3 "$k3"
    done
    echo "$c: a survivor alone in its view after $alone of $KILLS kills" | tee -a "$WORK/logs/results.txt"
done
[ "$bad" = 0 ] || { echo "FAIL: $bad kills" >&2; exit 1; }
echo PASS
