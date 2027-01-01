#!/bin/sh
# Runs in the Maven image: a CA and under it a certificate for the Java nodes and one for the jgroups-rs nodes, in
# /certs. The signing requests and extensions stay in the container's own /tmp.
set -eu
cd /certs
openssl req -x509 -newkey rsa:2048 -nodes -days 2 -subj "/CN=CA" -keyout ca.key -out ca.pem 2>/dev/null
printf 'subjectAltName=DNS:jgroups\nextendedKeyUsage=serverAuth,clientAuth\n' >/tmp/ext
for node in java rs; do
    openssl req -newkey rsa:2048 -nodes -subj "/CN=$node" -keyout $node.key -out /tmp/$node.csr 2>/dev/null
    openssl x509 -req -in /tmp/$node.csr -CA ca.pem -CAkey ca.key -CAserial /tmp/serial -CAcreateserial -days 2 \
        -extfile /tmp/ext -out $node.pem 2>/dev/null
    openssl pkcs12 -export -inkey $node.key -in $node.pem -passout pass:secret -out $node.p12
done
