#!/usr/bin/env bash
# Regenerates tests/vectors/xml.vectors: what the XML reader of the real jgroups-5.3.16.Final jar makes of the
# documents in XmlProbe.java. Requires Docker only.
set -euo pipefail

cd "$(dirname "$0")"

IMAGE=maven:3.9-eclipse-temurin-21@sha256:99e61abcff91a9b1333463bd8451fb18495d6eba9250ac66a338b518f8278320
TMP="$(mktemp)"
trap 'rm -f "$TMP"' EXIT

docker run --rm --name "${PREFIX:-jgroups}-xml-probe-$$" -v "$PWD/..:/tools:ro" "$IMAGE" bash -euc '
    cp /tools/vector-harness/pom.xml /tools/xml-probe/XmlProbe.java /tmp/
    cd /tmp
    mvn -B -q dependency:build-classpath -Dmdep.outputFile=/tmp/classpath >&2
    javac -encoding utf-8 -cp "$(cat /tmp/classpath)" -d /tmp/classes XmlProbe.java >&2
    java -Dfile.encoding=UTF-8 -cp "/tmp/classes:$(cat /tmp/classpath)" XmlProbe
' | grep -E '^xml	' >"$TMP"

cp "$TMP" ../../tests/vectors/xml.vectors
chmod 644 ../../tests/vectors/xml.vectors
echo "wrote tests/vectors/xml.vectors"
