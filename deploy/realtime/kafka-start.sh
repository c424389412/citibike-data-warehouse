#!/bin/bash
set -euo pipefail
conf=/opt/kafka/config/bike.properties
if [[ ! -f /var/lib/kafka/data/meta.properties ]]; then
  if [[ -n $(find /var/lib/kafka/data -mindepth 1 -maxdepth 1 -print -quit) ]]; then
    echo '[ERROR] Kafka data directory nonempty without metadata; refusing format'; exit 1
  fi
  /opt/kafka/bin/kafka-storage.sh format -t MkU3OEVBNTcwNTJENDM2Qk -c "$conf"
fi
exec /opt/kafka/bin/kafka-server-start.sh "$conf"
