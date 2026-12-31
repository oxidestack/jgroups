#!/usr/bin/env bash
# Records tests/file_ping/file_ping.expected: what jgroups-5.3.16.Final's FILE_PING and JDBC_PING2 do for the calls
# FilePing.java makes (text forms, the file format, the defaults and the statements each step runs).
#
# Requires Docker only: Maven compiles and runs it in a container and fetches the jar from Maven Central.
set -euo pipefail

cd "$(dirname "$0")"

OUT="${1:-../file_ping.expected}"
IMAGE=maven:3.9-eclipse-temurin-21@sha256:99e61abcff91a9b1333463bd8451fb18495d6eba9250ac66a338b518f8278320
TMP="$(mktemp)"
trap 'rm -f "$TMP"' EXIT

docker run --rm --name "jgroups-file-ping-$$" -v "$PWD:/recorder:ro" "$IMAGE" bash -euc '
    cp -r /recorder/pom.xml /recorder/src /tmp/
    cd /tmp
    mvn -B -q compile dependency:build-classpath -Dmdep.outputFile=/tmp/classpath >&2
    java -cp "target/classes:$(cat /tmp/classpath)" org.example.FilePing /tmp/file_ping.expected >&2
    cat /tmp/file_ping.expected
' >"$TMP"

cp "$TMP" "$OUT"
echo "wrote $OUT"
