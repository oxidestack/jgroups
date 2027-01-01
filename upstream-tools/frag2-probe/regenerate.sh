#!/usr/bin/env bash
# Regenerates tests/vectors/frag2_headers.vectors from the real JGroups jar. Requires Docker only: Maven fetches the jar
# named by ../vector-harness/pom.xml from Maven Central. The JVM's heap is capped, so that a fragment count too large
# to allocate fails at once.
set -euo pipefail

cd "$(dirname "$0")"

OUT="${1:-../../tests/vectors/frag2_headers.vectors}"
IMAGE=maven:3.9-eclipse-temurin-21@sha256:99e61abcff91a9b1333463bd8451fb18495d6eba9250ac66a338b518f8278320
TMP="$(mktemp)"
trap 'rm -f "$TMP"' EXIT

docker run --rm --name "jgroups-frag2-probe-$$" --memory 768m -v "$PWD/..:/tools:ro" "$IMAGE" bash -euc '
    cp /tools/vector-harness/pom.xml /tools/frag2-probe/Frag2Probe.java /tmp/
    cd /tmp
    mvn -B -q dependency:build-classpath -Dmdep.outputFile=/tmp/classpath >&2
    java -Xmx256m -Djava.net.preferIPv4Stack=true -cp "$(cat /tmp/classpath)" Frag2Probe.java
' | grep '^case=' >"$TMP"

cp "$TMP" "$OUT"
echo "wrote $OUT"
