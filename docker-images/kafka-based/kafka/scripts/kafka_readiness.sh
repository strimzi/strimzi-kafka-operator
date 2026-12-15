#!/usr/bin/env bash
set -e

file=/tmp/strimzi.properties
test -f $file

roles=$(grep -Po '(?<=^process.roles=).+' "$file")
if [[ "$roles" =~ "controller" ]] && [[ ! "$roles" =~ "broker" ]]; then
  # For controller only mode, check if it is listening on port 9090 (configured in controller.listener.names).
  # The kernel lists the TCP sockets in /proc/net/tcp (IPv4) and /proc/net/tcp6 (IPv6): the local address is
  # <address>:<port> with the port in hex (9090 is 2382), and the state 0A is LISTEN. A missing tcp6 file is ignored.
  grep -sqE '^ *[0-9]+: [0-9A-F]+:2382 [0-9A-F]+:[0-9A-F]+ 0A ' /proc/net/tcp /proc/net/tcp6
else
  # For combined or broker only mode, check readiness via HTTP endpoint exposed by Kafka Agent.
  # The endpoint returns 204 when broker state is 3 (RUNNING).
  curl http://localhost:8080/v1/ready/ --fail
fi
