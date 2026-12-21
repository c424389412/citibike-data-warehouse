#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$(realpath "$0")")/../.."
source scripts/common/runtime.sh
rounds=${1:-20}
[[ "$rounds" =~ ^[0-9]+$ ]] && (( rounds>=1 && rounds<=30 )) || { echo '[ERROR] rounds must be 1..30'; exit 1; }
sudo -v
# One bounded producer process; metadata refresh once at invocation start.
require_disk_gib "$BIKE_CAPTURE_MIN_GIB"
curl -fsS "$RT_API"/overview | python3 -c 'import json,sys; assert json.load(sys.stdin)["jobs-running"]>=2'
"${rt_compose[@]}" run --rm --no-deps -T producer --rounds "$rounds" --interval 60
