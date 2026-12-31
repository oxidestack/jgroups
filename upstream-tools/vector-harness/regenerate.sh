#!/usr/bin/env bash
# Regenerates tests/vectors/wire.vectors from the real jgroups-5.3.16.Final jar.
#
# Requires Docker only: the harness is compiled and run by Maven in a container, which fetches the jar from Maven
# Central. See ../README.md.
set -euo pipefail

cd "$(dirname "$0")"

OUT="${1:-../../tests/vectors/wire.vectors}"
IMAGE=maven:3.9-eclipse-temurin-21@sha256:99e61abcff91a9b1333463bd8451fb18495d6eba9250ac66a338b518f8278320
TMP="$(mktemp)"
trap 'rm -f "$TMP"' EXIT

# the harness is mounted read-only and copied, so the build leaves nothing on the host
docker run --rm --name "jgroups-vectors-$$" -v "$PWD:/harness:ro" "$IMAGE" bash -euc '
    cp -r /harness/pom.xml /harness/src /tmp/
    cd /tmp
    mvn -B -q compile dependency:build-classpath -Dmdep.outputFile=/tmp/classpath >&2
    java -cp "target/classes:$(cat /tmp/classpath)" Main /tmp/wire.vectors >&2
    cat /tmp/wire.vectors
' >"$TMP"

mkdir -p "$(dirname "$OUT")"
cp "$TMP" "$OUT"
echo "wrote $OUT"
