#!/usr/bin/env bash
# A jgroups-rs node and a jgroups-5.3.16.Final node discover each other through one PostgreSQL table with upstream's
# conf/jdbc-pg.xml: both join orders, a clean leave of each, and each of them killed as coordinator and as the other
# member. Fails on the first thing that does not happen.
#
# Requires Docker and the upstream/ submodule. Works under WORK (a directory Docker can mount); containers and the
# network are named PREFIX-* and removed at the end.
set -euo pipefail

here="$(cd "$(dirname "$0")" && pwd)"
repo="$(cd "$here/../.." && pwd)"
WORK="${WORK:-$HOME/.cache/jgroups-jdbc-ping-join}"
P="${PREFIX:-jgroups-jdbc-ping}"
MAVEN=maven:3.9-eclipse-temurin-21@sha256:99e61abcff91a9b1333463bd8451fb18495d6eba9250ac66a338b518f8278320
RUST=rust:1.98.0-bookworm
POSTGRES=postgres:18.1-alpine
mkdir -p "$WORK/java" "$WORK/bin" "$WORK/target" "$WORK/logs"

cleanup() {
    docker rm -f -v "$P-java" "$P-rs" "$P-pg" >/dev/null 2>&1 || true
    docker network rm "$P" >/dev/null 2>&1 || true
}
trap cleanup EXIT
cleanup

docker run --rm --name "$P-build" -v "$here:/src:ro" -v "$WORK/java:/out" "$MAVEN" bash -euc '
    mkdir /tmp/b && cp /src/pom.xml /src/Node.java /tmp/b/ && cd /tmp/b
    mvn -B -q compile dependency:copy-dependencies -DoutputDirectory=/out >&2
    cp target/classes/*.class /out/'
docker run --rm --name "$P-build" -v "$repo:/repo:ro" -v "$WORK/target:/target" -v "$WORK/bin:/out" "$RUST" bash -euc '
    cp -r /repo/Cargo.toml /repo/Cargo.lock /repo/src /tmp/ 2>/dev/null
    mkdir -p /tmp/upstream-tools/jdbc-ping-join && cp -r /repo/upstream-tools/jdbc-ping-join/rs-node /tmp/upstream-tools/jdbc-ping-join/
    CARGO_TARGET_DIR=/target cargo build -q --release --manifest-path /tmp/upstream-tools/jdbc-ping-join/rs-node/Cargo.toml
    cp /target/release/rs-node /out/'

# upstream writes a comment inside the JDBC_PING2 tag, which is not XML: it is left out
sed -e '/<!--$/,/-->$/{ /^ *<!--$/,/^ *-->$/d; }' \
    -e 's|jdbc:postgresql://localhost:5432/bela|jdbc:postgresql://pg:5432/bela|' "$repo/upstream/conf/jdbc-pg.xml" >"$WORK/jdbc-pg.xml"

docker network create "$P" >/dev/null
docker run -d --name "$P-pg" --network "$P" --network-alias pg -e POSTGRES_USER=bela -e POSTGRES_PASSWORD=secret \
    -e POSTGRES_DB=bela --tmpfs /var/lib/postgresql "$POSTGRES" >/dev/null

fail() {
    echo "FAIL: $*" >&2
    for node in java rs; do echo "--- $node" >&2; docker logs "$P-$node" 2>&1 | tail -30 >&2 || true; done
    exit 1
}

sql() { docker exec "$P-pg" psql -U bela -d bela -At -F ' ' -c "$1"; }

# wait_for <seconds> <command...>
wait_for() {
    local until=$((SECONDS + $1))
    shift
    until "$@"; do
        [ $SECONDS -lt $until ] || return 1
        sleep 0.2
    done
}

wait_for 60 docker exec "$P-pg" pg_isready -q -h pg -U bela || fail "PostgreSQL does not answer"

start() { # java|rs <cluster>
    docker rm -f "$P-$1" >/dev/null 2>&1 || true
    if [ "$1" = java ]; then
        docker run -d --name "$P-java" --network "$P" -v "$WORK/java:/h:ro" -v "$WORK/jdbc-pg.xml:/jdbc-pg.xml:ro" "$MAVEN" \
            java -cp '/h:/h/*' Node /jdbc-pg.xml "$2" java >/dev/null
    else
        docker run -d --name "$P-rs" --network "$P" -v "$WORK/bin:/h:ro" -v "$WORK/jdbc-pg.xml:/jdbc-pg.xml:ro" "$RUST" \
            /h/rs-node /jdbc-pg.xml "$2" rs >/dev/null
    fi
}

# grep reads the log to its end: with -q it stops at the match, docker logs dies of SIGPIPE and pipefail reports the
# line as absent
logged() { docker logs "$P-$1" 2>&1 | grep -- "$2" >/dev/null; }
last_view() { docker logs "$P-$1" 2>&1 | grep '^view ' | tail -1; }
view_is() { [[ "$(last_view "$1")" == "view $2 $3 "* ]]; }
rows() { sql "SELECT name, coord FROM jgroups WHERE cluster='$1' ORDER BY name" | tr '\n' ';'; }
rows_are() { [ "$(rows "$1")" = "$2" ]; }

# form <cluster> <first> <second>: the first is the coordinator
form() {
    start "$2" "$1"
    wait_for 30 view_is "$2" 1 "$2" || fail "$1: no first view"
    start "$3" "$1"
    wait_for 30 view_is "$2" 2 "$2" || fail "$1: $2 has no view of two"
    wait_for 30 view_is "$3" 2 "$2" || fail "$1: $3 has no view of two"
    wait_for 20 logged "$2" "got .*hello from $3" || fail "$1: $2 did not get $3's message"
    wait_for 20 logged "$3" "got .*hello from $2" || fail "$1: $3 did not get $2's message"
    local want
    if [ "$2" = java ]; then want='java t;rs f;'; else want='java f;rs t;'; fi
    wait_for 30 rows_are "$1" "$want" || fail "$1: rows are '$(rows "$1")', not '$want'"
    echo "$1: one view, both ways; rows of $2 as coordinator:"
    sql "SELECT address, name, ip, coord FROM jgroups WHERE cluster='$1' ORDER BY name"
    for node in java rs; do
        docker exec "$P-$node" touch /tmp/dump
        wait_for 20 logged "$node" '^dump ' || fail "$1: no dump of $node"
        echo "$node reads: $(docker logs "$P-$node" 2>&1 | grep '^dump ')"
    done
}

# leave <cluster> <node> <rows left>
leave() {
    docker exec "$P-$2" touch /tmp/leave
    wait_for 30 logged "$2" '^left' || fail "$1: $2 did not leave"
    wait_for 30 rows_are "$1" "$3" || fail "$1: after $2 left, rows are '$(rows "$1")', not '$3'"
    echo "$1: $2 left, rows '$3'"
}

# kill_one <cluster> <node killed> <survivor>
kill_one() {
    local from=$SECONDS
    docker kill "$P-$2" >/dev/null
    wait_for 150 view_is "$3" 1 "$3" || fail "$1: $3 did not remove the killed $2"
    wait_for 30 rows_are "$1" "$3 t;" || fail "$1: after $2 was killed, rows are '$(rows "$1")'"
    echo "$1: $2 killed, $3 has the view of one and the only row, after $((SECONDS - from)) s"
    leave "$1" "$3" ''
}

form java-first java rs
leave java-first rs 'java t;'
leave java-first java ''

form rs-first rs java
leave rs-first rs 'java t;'
leave rs-first java ''

form kill-rs-member java rs
kill_one kill-rs-member rs java
form kill-java-member rs java
kill_one kill-java-member java rs
form kill-java-coord java rs
kill_one kill-java-coord java rs
form kill-rs-coord rs java
kill_one kill-rs-coord rs java

for node in java rs; do docker logs "$P-$node" >"$WORK/logs/$node.log" 2>&1 || true; done
echo PASS
