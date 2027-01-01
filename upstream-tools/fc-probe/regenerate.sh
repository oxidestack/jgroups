#!/usr/bin/env bash
# Regenerates tests/vectors/flow_control.vectors from the real jgroups-5.3.16.Final jar. Requires Docker only: Maven fetches the
# jar named by ../vector-harness/pom.xml from Maven Central.
set -euo pipefail

cd "$(dirname "$0")"

OUT="${1:-../../tests/vectors/flow_control.vectors}"
IMAGE=maven:3.9-eclipse-temurin-21@sha256:99e61abcff91a9b1333463bd8451fb18495d6eba9250ac66a338b518f8278320
TMP="$(mktemp)"
trap 'rm -f "$TMP"' EXIT

docker run --rm --name "jgroups-1775-fc-probe" -v "$PWD/..:/tools:ro" "$IMAGE" bash -euc '
    cp /tools/vector-harness/pom.xml /tools/fc-probe/FcProbe.java /tmp/
    cd /tmp
    mvn -B -q dependency:build-classpath -Dmdep.outputFile=/tmp/classpath >&2
    java -cp "$(cat /tmp/classpath)" FcProbe.java
' >"$TMP"

cp "$TMP" "$OUT"
echo "wrote $OUT"
