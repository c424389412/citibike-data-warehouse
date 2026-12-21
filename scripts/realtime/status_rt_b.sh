#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$(realpath "$0")")/../.."
source scripts/common/runtime.sh
curl -fsS "$RT_API"/jobs/overview | python3 -c 'import json,sys; [print(j["jid"],j["state"],j["name"]) for j in json.load(sys.stdin)["jobs"]]'
"${rt_compose[@]}" ps
sudo mysql -e 'SELECT COUNT(*) FROM bike_dw.rt_station_latest; SELECT COUNT(*) FROM bike_dw.rt_region_5m; SELECT COUNT(*) FROM bike_dw.rt_region_15m;'
df -h /
