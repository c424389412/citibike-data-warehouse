#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$(realpath "$0")")/../.."
sudo docker compose -f deploy/realtime/compose.yaml stop
# Explicitly opt in to switching back to offline mode.
if [[ ${1:-} == --resume-spark ]]; then
    sudo docker start spark-master spark-worker01 spark-worker02
fi
