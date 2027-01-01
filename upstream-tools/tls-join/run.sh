#!/usr/bin/env bash
# mTLS between a jgroups-rs node and a jgroups-5.3.16.Final node whose socket factory is the one Keycloak 26.5.3 builds.
# With certificates of one CA they form a view of two and hear each other, in both join orders; with certificates of
# different CAs neither enters the other's view, in both join orders: once with the second node wholly of the other CA,
# once with it trusting the first one's CA and holding a certificate of the other, so that only the first node's check
# of it stands in the way. Fails on the first thing that does not happen.
#
# Requires Docker. Keys and certificates are made by openssl on every run, under WORK (a directory Docker can mount),
# where the node logs stay. Containers and the network are named PREFIX-* and removed at the end.
set -euo pipefail

here="$(cd "$(dirname "$0")" && pwd)"
repo="$(cd "$here/../.." && pwd)"
WORK="${WORK:-$HOME/.cache/jgroups-tls-join}"
P="${PREFIX:-jgroups-tls-join}"
MAVEN=maven:3.9-eclipse-temurin-21@sha256:99e61abcff91a9b1333463bd8451fb18495d6eba9250ac66a338b518f8278320
RUST=rust:1.98.0-bookworm
mkdir -p "$WORK/java" "$WORK/bin" "$WORK/target" "$WORK/certs" "$WORK/logs"

cleanup() {
    docker rm -f -v "$P-first" "$P-second" "$P-build" >/dev/null 2>&1 || true
    docker network rm "$P" >/dev/null 2>&1 || true
}
trap cleanup EXIT
cleanup

docker run --rm --name "$P-build" -v "$here:/src:ro" -v "$WORK/java:/out" "$MAVEN" bash -euc '
    mkdir /tmp/b && cp /src/pom.xml /src/Node.java /tmp/b/ && cd /tmp/b
    mvn -B -q compile dependency:copy-dependencies -DoutputDirectory=/out >&2
    cp target/classes/*.class /out/'
docker run --rm --name "$P-build" -v "$repo:/repo:ro" -v "$WORK/target:/target" -v "$WORK/bin:/out" "$RUST" bash -euc '
    cp -r /repo/Cargo.toml /repo/Cargo.lock /repo/src /tmp/
    mkdir -p /tmp/upstream-tools/tls-join && cp -r /repo/upstream-tools/tls-join/rs-node /tmp/upstream-tools/tls-join/
    CARGO_TARGET_DIR=/target cargo build -q --release --manifest-path /tmp/upstream-tools/tls-join/rs-node/Cargo.toml
    cp /target/release/rs-node /out/'

# two CAs, and under each a certificate for a Java node and one for a jgroups-rs node
docker run --rm --name "$P-build" -v "$WORK/certs:/c" "$MAVEN" bash -euc '
    cd /c
    for ca in one two; do
        openssl req -x509 -newkey rsa:2048 -nodes -days 2 -subj "/CN=CA $ca" -keyout $ca-ca.key -out $ca-ca.pem 2>/dev/null
        for node in java rs; do
            openssl req -newkey rsa:2048 -nodes -subj "/CN=$node" -keyout $ca-$node.key -out $node.csr 2>/dev/null
            printf "subjectAltName=DNS:jgroups\nextendedKeyUsage=serverAuth,clientAuth\n" >ext
            openssl x509 -req -in $node.csr -CA $ca-ca.pem -CAkey $ca-ca.key -CAcreateserial -days 2 -extfile ext -out $ca-$node.pem 2>/dev/null
            openssl pkcs12 -export -inkey $ca-$node.key -in $ca-$node.pem -passout pass:secret -out $ca-$node.p12
        done
    done
    rm ext ./*.csr'

docker network create "$P" >/dev/null

fail() {
    echo "FAIL: $*" >&2
    for node in first second; do echo "--- $node" >&2; docker logs "$P-$node" 2>&1 | grep -E "^(probe|view)|Exception" | head -20 >&2 || true; docker logs "$P-$node" 2>&1 | tail -15 >&2 || true; done
    exit 1
}

# start <first|second> <java|rs> <one|two: its certificate's CA> <one|two: the CA it trusts>
start() {
    if [ "$2" = java ]; then
        docker run -d --name "$P-$1" --hostname "jg-$1" --network "$P" --network-alias "jg-$1" \
            -v "$WORK/java:/h:ro" -v "$WORK/certs:/c:ro" "$MAVEN" \
            java -cp '/h:/h/*' Node "/c/$3-java.p12" "/c/$4-ca.pem" jg-first "$1-java" >/dev/null
    else
        docker run -d --name "$P-$1" --hostname "jg-$1" --network "$P" --network-alias "jg-$1" \
            -v "$WORK/bin:/h:ro" -v "$WORK/certs:/c:ro" "$RUST" \
            /h/rs-node "/c/$3-rs.pem" "/c/$3-rs.key" "/c/$4-ca.pem" jg-first "$1-rs" >/dev/null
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
        sleep 0.5
    done
}

# keep <case>: the logs, then the nodes go
keep() {
    for node in first second; do
        docker logs "$P-$node" >"$WORK/logs/$1.$node.log" 2>&1
        docker rm -f -v "$P-$node" >/dev/null
    done
}

# joined <first kind> <second kind>
joined() {
    local name="$1-then-$2"
    start first "$1" one one
    wait_for 60 logged first '^view 1 ' || fail "$name: the first node has no view"
    start second "$2" one one
    wait_for 30 logged second '^probe accepted' || fail "$name: the probe of the first node"
    for node in first second; do
        wait_for 60 logged "$node" '^view 2 ' || fail "$name: the $node node has no view of two"
    done
    wait_for 30 logged first "^got hello from second-$2" || fail "$name: the first node did not hear the second"
    wait_for 30 logged second "^got hello from first-$1" || fail "$name: the second node did not hear the first"
    echo "$name, one CA: a view of two, messages both ways"
    keep "$name"
}

# refused <first kind> <second kind> <the CA the second node trusts>
refused() {
    local name="$1-then-$2-trusting-$3"
    start first "$1" one one
    wait_for 60 logged first '^view 1 ' || fail "$name: the first node has no view"
    start second "$2" two "$3"
    wait_for 60 logged second '^probe refused: ' || fail "$name: the second node's connection was not refused"
    wait_for 60 logged second '^view 1 ' || fail "$name: the second node did not go on alone"
    sleep 15
    for node in first second; do
        ! logged "$node" '^view 2 |^got ' || fail "$name: the $node node let the other in"
    done
    local probe
    probe="$(docker logs "$P-second" 2>&1 | grep -m1 '^probe refused: ')" || true
    # a TLS reason, not a closed or unreachable port
    grep -qE 'SSL|PKIX|certificate|Certificate|UnknownIssuer|BadSignature|DecryptError|UnknownCA|unknown_ca' <<<"$probe" ||
        fail "$name: refused for another reason: $probe"
    echo "$name: each alone; $probe"
    keep "$name"
}

joined java rs
joined rs java
refused java rs two
refused rs java two
refused java rs one
refused rs java one
echo PASS
