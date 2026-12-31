#!/usr/bin/env bash
# Records tests/open_stack/open_stack.expected: what jgroups-5.3.16.Final answers to the calls OpenStack.java makes.
#
# Requires Docker only: Maven compiles and runs it in a container and fetches the jar from Maven Central.
set -euo pipefail

cd "$(dirname "$0")"

OUT="${1:-../open_stack.expected}"
IMAGE=maven:3.9-eclipse-temurin-21@sha256:99e61abcff91a9b1333463bd8451fb18495d6eba9250ac66a338b518f8278320
TMP="$(mktemp)"
trap 'rm -f "$TMP"' EXIT

docker run --rm --name "jgroups-open-stack-$$" -v "$PWD:/recorder:ro" "$IMAGE" bash -euc '
    cp -r /recorder/pom.xml /recorder/src /tmp/
    cd /tmp
    mvn -B -q compile dependency:build-classpath -Dmdep.outputFile=/tmp/classpath >&2
    java -cp "target/classes:$(cat /tmp/classpath)" org.example.OpenStack /tmp/open_stack.expected >&2
    cat /tmp/open_stack.expected
' >"$TMP"

cp "$TMP" "$OUT"
echo "wrote $OUT"
