#!/usr/bin/env bash
# Records what the JDK's trust manager, set up as Keycloak 26.5.3 sets it up for its JGroups certificate, accepts when
# the one trusted certificate is a version 1 self-signed one. Every key and certificate is made on the run.
# Requires Docker; the container is named PREFIX-probe and removed at the end.
set -euo pipefail

here="$(cd "$(dirname "$0")" && pwd)"
P="${PREFIX:-jgroups-tls-join}"
MAVEN=maven:3.9-eclipse-temurin-21@sha256:99e61abcff91a9b1333463bd8451fb18495d6eba9250ac66a338b518f8278320
trap 'docker rm -f -v "$P-probe" >/dev/null 2>&1 || true' EXIT

docker run --rm --name "$P-probe" -v "$here:/src:ro" "$MAVEN" bash -euc '
    mkdir /tmp/p && cd /tmp/p
    cat >ca.cnf <<CNF
[ca]
default_ca=d
[d]
database=index
new_certs_dir=.
default_md=sha256
policy=p
unique_subject=no
rand_serial=yes
[p]
commonName=supplied
CNF
    : >index
    key() { openssl genrsa -out "$1.key" 2048 2>/dev/null; openssl req -new -key "$1.key" -subj "/CN=$2" -out "$1.csr"; }
    # self <name> <key> <notBefore> <notAfter>: self-signed, no extensions, so version 1
    self() { openssl ca -batch -notext -config ca.cnf -selfsign -keyfile "$2.key" -in "$2.csr" -startdate "$3" -enddate "$4" -out "$1.pem" 2>/dev/null; }
    now=20200101000000Z later=20490101000000Z
    key one jgroups; key other jgroups; key leaf jgroups
    self trusted one $now $later
    self expired one 20010101000000Z 20020101000000Z
    self future one 20480101000000Z $later
    self same-name-other-key other $now $later
    self same-name-same-key one $now $later
    openssl x509 -req -in leaf.csr -CA trusted.pem -CAkey one.key -set_serial 7 -days 2 -out issued-by-trusted.pem 2>/dev/null
    openssl x509 -in trusted.pem -outform der -out t.der
    size=$(stat -c %s t.der)
    last=$(tail -c 1 t.der | od -An -tu1 | tr -d " ")
    { head -c $((size - 1)) t.der; printf "\\$(printf %o $((last ^ 1)))"; } >c.der
    openssl x509 -inform der -in c.der -out changed-signature-byte.pem

    mkdir out && javac -d out /src/TrustProbe.java
    probe() { java -cp out TrustProbe "$@"; }
    echo "== the trusted certificate and others against it"
    probe trusted.pem trusted.pem same-name-same-key.pem changed-signature-byte.pem same-name-other-key.pem issued-by-trusted.pem
    echo "== an expired certificate, itself the trusted one"
    probe expired.pem expired.pem
    echo "== a certificate not valid yet, itself the trusted one"
    probe future.pem future.pem'
