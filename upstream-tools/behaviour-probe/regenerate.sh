#!/usr/bin/env bash
# Regenerates tests/vectors/behaviour.vectors from the real jgroups-5.3.16.Final jar. Requires Docker only: Maven
# fetches the jar named by ../vector-harness/pom.xml from Maven Central. The message flags come from a run of three
# nodes in one container; a line appears once whatever the run sent.
set -euo pipefail

cd "$(dirname "$0")"

OUT="${1:-../../tests/vectors/behaviour.vectors}"
IMAGE=maven:3.9-eclipse-temurin-21@sha256:99e61abcff91a9b1333463bd8451fb18495d6eba9250ac66a338b518f8278320
TMP="$(mktemp)"
trap 'rm -f "$TMP"' EXIT

docker run --rm --name "jgroups-behaviour-probe-$$" -v "$PWD/..:/tools:ro" "$IMAGE" bash -euc '
    cp /tools/vector-harness/pom.xml /tools/behaviour-probe/BehaviourProbe.java /tmp/
    cd /tmp
    mvn -B -q dependency:build-classpath -Dmdep.outputFile=/tmp/classpath >&2
    java -Djava.net.preferIPv4Stack=true -cp "$(cat /tmp/classpath)" BehaviourProbe.java
' | grep -E '^(flags|dont_block|time|hosts|ipv4hosts|tcp|name|rtt)\.' >"$TMP"

cp "$TMP" "$OUT"
echo "wrote $OUT"
