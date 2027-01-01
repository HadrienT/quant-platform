#!/usr/bin/env bash
# Kafka healthcheck, run inside the broker's container: healthy when the broker ANSWERS.
#
#   kafka_health.sh [host] [port]
#
# It sends an ApiVersions request (the first request of any Kafka client) and reads the
# reply, with bash only. The command line tool that does the same starts a JVM: measured
# on 2027-01-01 at about 3 s of CPU every 10 s, far more than the broker itself, on the
# broker's own quota (issue #45). A bare TCP connection would not do: the kernel accepts
# it for a frozen process, and the port opens before the broker serves requests.
set -euo pipefail

host="${1:-localhost}"
port="${2:-9092}"

# Everything after this line is bounded: a frozen broker never replies.
if [[ -z "${KAFKA_HEALTH_BOUNDED:-}" ]]; then
  KAFKA_HEALTH_BOUNDED=1 exec timeout 5 bash "$0" "$host" "$port"
fi

exec 3<>"/dev/tcp/$host/$port"
# size=10 | api_key=18 (ApiVersions) | version=0 | correlation_id=1 | client_id=null
printf '\x00\x00\x00\x0a\x00\x12\x00\x00\x00\x00\x00\x01\xff\xff' >&3
# The reply: size (4 bytes) | correlation_id=1 | error_code=0
reply="$(head -c 10 <&3 | od -An -v -tx1 | tr -d ' \n')"
if [[ "${reply:8}" != "000000010000" ]]; then
  echo "unexpected reply from $host:$port: '$reply'" >&2
  exit 1
fi
