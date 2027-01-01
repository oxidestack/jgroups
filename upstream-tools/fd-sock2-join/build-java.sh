#!/bin/sh
# Runs in the Maven image: compiles Node.java from /src and leaves its classes and the jar's in /out.
set -eu
mkdir /tmp/b
cp /src/pom.xml /src/Node.java /tmp/b/
cd /tmp/b
mvn -B -q compile dependency:copy-dependencies -DoutputDirectory=/out >&2
cp target/classes/*.class /out/
