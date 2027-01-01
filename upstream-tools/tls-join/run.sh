#!/usr/bin/env bash
# mTLS between a jgroups-rs node and a jgroups-5.3.16.Final node whose socket factory is the one Keycloak 26.5.3 builds.
# With certificates of one CA they form a view of two and hear each other, in both join orders; with certificates of
# different CAs neither enters the other's view, in both join orders: once with the second node wholly of the other CA,
# once with it trusting the first one's CA and holding a certificate of the other, so that only the first node's check
# of it stands in the way. Then the same with the certificate a real Keycloak 26.5.3 generates and keeps in its database
# (version 1, self-signed, no subject alternative name), which each node pins: a probe of that Keycloak's own cluster
# port, a view of two in both join orders, refusal of a second such certificate, and a rotation from one to the other on
# running channels. Fails on the first thing that does not happen.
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
KEYCLOAK=quay.io/keycloak/keycloak:26.5.3
POSTGRES=postgres:18.1-alpine
mkdir -p "$WORK/java" "$WORK/bin" "$WORK/target" "$WORK/certs" "$WORK/logs"

cleanup() {
    docker rm -f -v "$P-first" "$P-second" "$P-third" "$P-build" "$P-kc" "$P-db" >/dev/null 2>&1 || true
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
    for node in first second third; do docker logs "$P-$node" >"$WORK/logs/failed.$node.log" 2>&1 || true; done
    for node in first second third; do echo "--- $node" >&2; docker logs "$P-$node" 2>&1 | grep -E "^(probe|view)|Exception" | head -20 >&2 || true; docker logs "$P-$node" 2>&1 | tail -15 >&2 || true; done
    exit 1
}

# Keycloak's JGroups certificate and key, as its database holds them, into $WORK/certs/<name>.{pem,key,p12}. The row
# is made when a Keycloak starts and finds none.
sql() { docker exec "$P-db" psql -U postgres -d kc -Atc "$1"; }
row() { sql "select value from server_config where server_config_key='crt_jgroups'" 2>/dev/null; }
has_row() { [ -n "$(row)" ]; }
kc_ready() { docker logs "$P-kc" 2>&1 | grep 'started in' >/dev/null; }

# wait_for <seconds> <command...>
wait_for() {
    local until=$((SECONDS + $1))
    shift
    until "$@"; do
        [ $SECONDS -lt $until ] || return 1
        sleep 0.5
    done
}

# field <json> <name>
field() { sed -E "s/.*\"$2\":\"([^\"]*)\".*/\1/" <<<"$1"; }

# pem <label>: the base64 line on stdin as a PEM block
pem() {
    printf -- '-----BEGIN %s-----\n' "$1"
    # a blank line before END is not PEM: the substitution drops the last newline and echo puts one back
    echo "$(fold -w64)"
    printf -- '-----END %s-----\n' "$1"
}

# keycloak_certificate <name>
keycloak_certificate() {
    docker rm -f -v "$P-kc" >/dev/null 2>&1 || true
    sql "delete from server_config where server_config_key='crt_jgroups'" >/dev/null 2>&1 || true
    docker run -d --name "$P-kc" --hostname jg-kc --network "$P" --network-alias jg-kc -e KC_DB=postgres \
        -e KC_DB_URL="jdbc:postgresql://$P-db/kc" -e KC_DB_USERNAME=postgres -e KC_DB_PASSWORD=secret \
        "$KEYCLOAK" start-dev --cache=ispn >/dev/null
    wait_for 180 kc_ready || fail "Keycloak did not start"
    has_row || fail "Keycloak stored no certificate"
    local json
    json="$(row)"
    field "$json" crt | pem CERTIFICATE >"$WORK/certs/$1.pem"
    field "$json" prvKey | pem 'RSA PRIVATE KEY' >"$WORK/certs/$1.key"
    docker run --rm --name "$P-build" -v "$WORK/certs:/c" "$MAVEN" bash -euc "
        cd /c
        openssl x509 -in $1.pem -noout -text | grep -E 'Version: 1 |Subject: |Issuer: |Not (Before|After)'
        openssl x509 -in $1.pem -noout -text | grep 'Version: 1 ' >/dev/null
        openssl pkcs12 -export -inkey $1.key -in $1.pem -passout pass:secret -out $1.p12"
}

# start <first|second|third> <java|rs> <identity: one|two|kc-old|kc-new> <trusted: one|two|kc-old|kc-new> [next]
# One and two are certificate authorities; kc-old and kc-new are Keycloak's certificates, which are pinned. With a
# next identity the node takes that one into use when told to.
start() {
    local id="$3" trust="$4" pinned=() next=()
    case "$3" in
        kc-*) pinned=(-e PINNED=1) ;;
        *) id="$3-$2" trust="$4-ca" ;;
    esac
    [ $# -lt 5 ] || next=("/c/$5.p12" "/c/$5.pem")
    if [ "$2" = java ]; then
        docker run -d --name "$P-$1" --hostname "jg-$1" --network "$P" --network-alias "jg-$1" \
            -v "$WORK/java:/h:ro" -v "$WORK/certs:/c:ro" "$MAVEN" \
            java -cp '/h:/h/*' Node "/c/$id.p12" "/c/$trust.pem" jg-first "$1-java" ${next[@]+"${next[@]}"} >/dev/null
    else
        docker run -d --name "$P-$1" --hostname "jg-$1" --network "$P" --network-alias "jg-$1" \
            ${pinned[@]+"${pinned[@]}"} ${5+-e NEXT="$5"} \
            -v "$WORK/bin:/h:ro" -v "$WORK/certs:/c:ro" "$RUST" \
            /h/rs-node "/c/$id.pem" "/c/$id.key" "/c/$trust.pem" jg-first "$1-rs" >/dev/null
    fi
}

# not grep -q: it stops at the first match, docker logs dies of the closed pipe, and pipefail calls that "not logged"
logged() { docker logs "$P-$1" 2>&1 | grep -E -- "$2" >/dev/null; }

# keep <case> <node>...: the logs, then the nodes go
keep() {
    local name="$1" node
    shift
    for node in "$@"; do
        docker logs "$P-$node" >"$WORK/logs/$name.$node.log" 2>&1
        docker rm -f -v "$P-$node" >/dev/null
    done
}

# joined <first kind> <second kind> <first's identity> <second's identity> (each trusting what "$5" names)
joined() {
    local name="$1-then-$2-$3"
    start first "$1" "$3" "$5"
    wait_for 60 logged first '^view 1 ' || fail "$name: the first node has no view"
    start second "$2" "$4" "$5"
    wait_for 30 logged second '^probe accepted' || fail "$name: the probe of the first node"
    for node in first second; do
        wait_for 60 logged "$node" '^view 2 ' || fail "$name: the $node node has no view of two"
    done
    wait_for 30 logged first "^got hello from second-$2" || fail "$name: the first node did not hear the second"
    wait_for 30 logged second "^got hello from first-$1" || fail "$name: the second node did not hear the first"
    echo "$name, trusting $5: a view of two, messages both ways"
    keep "$name" first second
}

# refused <first kind> <second kind> <first's identity> <its trusted> <second's identity> <its trusted>
refused() {
    local name="$1-then-$2-$5-trusting-$6"
    start first "$1" "$3" "$4"
    wait_for 60 logged first '^view 1 ' || fail "$name: the first node has no view"
    start second "$2" "$5" "$6"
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
    keep "$name" first second
}

# rotated <first kind> <second kind>: two nodes on the old certificate take the new one while running, and a third node
# that has only the new one, of the first one's kind, then joins them and exchanges messages over new connections
rotated() {
    local name="rotation-$1-then-$2"
    start first "$1" kc-old kc-old kc-new
    wait_for 60 logged first '^view 1 ' || fail "$name: the first node has no view"
    start second "$2" kc-old kc-old kc-new
    for node in first second; do
        wait_for 60 logged "$node" '^view 2 ' || fail "$name: the $node node has no view of two"
    done
    for node in first second; do docker exec "$P-$node" touch /tmp/rotate; done
    for node in first second; do
        wait_for 30 logged "$node" '^rotated' || fail "$name: the $node node did not rotate"
    done
    start third "$1" kc-new kc-new
    wait_for 30 logged third '^probe accepted' || fail "$name: the third node's probe of the first"
    for node in first second third; do
        wait_for 60 logged "$node" '^view 3 ' || fail "$name: the $node node has no view of three"
    done
    wait_for 30 logged first "^got hello from third-$1" || fail "$name: the first node did not hear the third"
    wait_for 30 logged third "^got hello from first-$1" || fail "$name: the third node did not hear the first"
    # Under a jgroups-rs coordinator the second and the third node get no address for each other, over plain TCP too,
    # so what they do between themselves is looked at only under a Java one.
    if [ "$1" = java ]; then
        wait_for 30 logged second "^got hello from third-$1" || fail "$name: the second node did not hear the third"
        wait_for 30 logged third "^got hello from second-$2" || fail "$name: the third node did not hear the second"
    fi
    echo "$name: a view of three after the rotation"
    keep "$name" first second third
}

joined java rs one one one
joined rs java one one one
refused java rs one one two two
refused rs java one one two two
refused java rs one one two one
refused rs java one one two one

docker run -d --name "$P-db" --network "$P" -e POSTGRES_PASSWORD=secret -e POSTGRES_DB=kc "$POSTGRES" >/dev/null
db_ready() { sql 'select 1' >/dev/null 2>&1 && docker logs "$P-db" 2>&1 | grep 'init process complete' >/dev/null; }
wait_for 60 db_ready || fail "PostgreSQL did not start"
keycloak_certificate kc-old

# the running Keycloak itself, on its cluster port
kc_probe() {
    docker run --rm --name "$P-build" --network "$P" -e PINNED=1 -e PROBE_ONLY=1 -v "$WORK/bin:/h:ro" \
        -v "$WORK/certs:/c:ro" "$RUST" /h/rs-node "/c/$1.pem" "/c/$1.key" "/c/$2.pem" jg-kc probe-rs
}
answer="$(kc_probe kc-old kc-old)"
echo "Keycloak's cluster port, with its certificate: $answer"
[ "$answer" = "probe accepted" ] || fail "Keycloak did not accept, or was not accepted"

keycloak_certificate kc-new
answer="$(kc_probe kc-old kc-old)"
echo "Keycloak's cluster port, with a certificate it no longer has: $answer"
case "$answer" in "probe refused: "*) ;; *) fail "the old certificate was accepted" ;; esac
docker rm -f -v "$P-kc" >/dev/null

joined java rs kc-old kc-old kc-old
joined rs java kc-old kc-old kc-old
refused java rs kc-old kc-old kc-new kc-new
refused rs java kc-old kc-old kc-new kc-new
refused java rs kc-old kc-old kc-new kc-old
refused rs java kc-old kc-old kc-new kc-old
rotated java rs
rotated rs java
echo PASS
