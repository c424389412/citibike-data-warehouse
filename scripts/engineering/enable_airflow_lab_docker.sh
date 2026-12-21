#!/usr/bin/env bash
set -euo pipefail
# Explicit user opt-in: unrestricted Docker access is effectively root access.
[[ ${1:-} == --accept-root-equivalent-docker ]] || { echo 'STOP: this grants the project user passwordless Docker access (root-equivalent). Pass --accept-root-equivalent-docker only on this trusted single-user lab.'; exit 2; }
user=$(id -un)
[[ $user =~ ^[a-z_][a-z0-9_-]*$ && $user != root && -x /usr/bin/docker ]]
sudo -v
file=/etc/sudoers.d/bike-airflow-docker
localfile=$(mktemp); trap 'rm -f "$localfile"' EXIT
printf '%s ALL=(root) NOPASSWD: /usr/bin/docker\n' "$user" > "$localfile"
sudo visudo -cf "$localfile"
if sudo test -e "$file"; then sudo cmp "$localfile" "$file" || { echo '[STOP] Existing sudoers rule differs'; exit 1; }; else sudo install -o root -g root -m 0440 "$localfile" "$file"; fi
sudo visudo -c
sudo -n -k /usr/bin/docker version --format '{{.Server.Version}}'
echo '[SUCCESS] Explicit lab Docker permission configured'
