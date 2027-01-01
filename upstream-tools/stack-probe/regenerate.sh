#!/usr/bin/env bash
# Regenerates tests/vectors/stack.vectors and src/conf/attributes.txt from the real jgroups-5.3.16.Final jar: every
# attribute of the protocols jgroups-rs runs, JGroups's value syntax, the effective attributes of a channel on
# infinispan-tcp.xml (with system properties and environment variables set) and what it refuses. Requires Docker only.
set -euo pipefail

cd "$(dirname "$0")"

IMAGE=maven:3.9-eclipse-temurin-21@sha256:99e61abcff91a9b1333463bd8451fb18495d6eba9250ac66a338b518f8278320
TMP="$(mktemp)"
trap 'rm -f "$TMP"' EXIT

docker run --rm --name "${PREFIX:-jgroups}-stack-probe-$$" -v "$PWD/..:/tools:ro" "$IMAGE" bash -euc '
    cp /tools/vector-harness/pom.xml /tools/stack-probe/StackProbe.java /tools/stack-probe/infinispan-tcp.xml /tmp/
    cd /tmp
    mvn -B -q dependency:build-classpath -Dmdep.outputFile=/tmp/classpath >&2
    mvn -B -q dependency:copy -Dartifact=com.h2database:h2:2.3.232 -DoutputDirectory=/tmp/h2 >&2
    CP="$(cat /tmp/classpath):/tmp/h2/h2-2.3.232.jar"
    javac -cp "$CP" -d /tmp/classes StackProbe.java >&2
    probe() { java -Djava.net.preferIPv4Stack=true "$@"; }
    P="-cp /tmp/classes:$CP"
    probe $P StackProbe attributes
    probe $P StackProbe values
    probe $P StackProbe spec file infinispan-tcp.xml
    probe -Djgroups.bind_addr=127.0.0.1 -Djgroups.bind_port=7900 -Djgroups.external_addr=10.1.2.3 \
          -Djgroups.external_port=12345 $P StackProbe spec properties infinispan-tcp.xml
    probe -Djgroups.bind.address=127.0.0.1 -Djgroups.tcp.port=7777 -Djgroups.port_range=3 -Djgroups.frag_size=30k \
          -Djgroups.max_credits=2m -Djgroups.tcp.linger=5 -Djgroups.thread_pool.max_threads=7 $P StackProbe spec variables infinispan-tcp.xml
    env jgroups.bind_port=7901 jgroups.external_addr=10.9.8.7 java -Djava.net.preferIPv4Stack=true $P StackProbe spec environment infinispan-tcp.xml
    # a system property beats the environment variable of its name, both beat the XML
    env jgroups.bind_port=7901 java -Djava.net.preferIPv4Stack=true -Djgroups.bind_port=7902 $P StackProbe spec both infinispan-tcp.xml
    # what the XML leaves out, a property fills in
    printf "%s" "<config><TCP/><TCPPING/><pbcast.NAKACK2/><UNICAST3/><pbcast.STABLE/><pbcast.GMS/></config>" >minimal.xml
    probe -Djgroups.bind_addr=127.0.0.1 -Djgroups.bind_port=7905 -Djgroups.external_port=7 $P StackProbe spec absent minimal.xml
    error() { probe $P StackProbe error "$1" "<config>$2</config>"; }
    error unknown-attribute "<TCP no_such_attribute=\"1\"/>"
    error unknown-component-attribute "<TCP thread_pool.no_such=\"1\"/>"
    error unknown-gms "<TCP/><pbcast.GMS nope=\"x\"/>"
    error bad-int "<TCP port_range=\"many\"/>"
    error bad-bytes "<TCP send_buf_size=\"large\"/>"
    error bad-time "<TCP sock_conn_timeout=\"soon\"/>"
    error bad-bool "<TCP tcp_nodelay=\"yes\"/>"
    error bad-double "<TCP/><UFC min_threshold=\"half\"/>"
    error bad-bind-addr "<TCP bind_addr=\"no-such-host.invalid\"/>"
    error bad-bundler "<TCP bundler_type=\"no-such-bundler\"/>"
    error port-range-of-bytes "<TCP port_range=\"1k\"/>"
' | grep -E '^(attr|subst|bytes|time|stack|spec|address|error)	' >"$TMP"

grep -v '^attr	' "$TMP" >../../tests/vectors/stack.vectors
grep '^attr	' "$TMP" | cut -f2- >../../src/conf/attributes.txt
echo "wrote tests/vectors/stack.vectors and src/conf/attributes.txt"
