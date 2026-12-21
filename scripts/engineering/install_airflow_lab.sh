#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$(realpath "$0")")/../.."
[[ $(id -u) != 0 ]] || { echo '[STOP] Run as the ordinary project owner'; exit 1; }
[[ $(df -Pk / | awk 'NR==2 {print $4}') -ge $((7*1024*1024)) ]] || { echo '[STOP] Need 7 GiB free before installation'; exit 1; }
umask 077
AFH="$HOME/.bike-airflow"; VENV="$HOME/venvs/bike-airflow"; mkdir -p "$AFH" "$HOME/venvs"; chmod 700 "$AFH"
python3 -c 'import sys; assert sys.version_info[:2]==(3,10),sys.version'
ver=3.2.1
if [[ ! -s "$AFH/constraints.txt" ]]; then
  curl -fLsS --retry 2 --connect-timeout 15 --max-time 120 "https://raw.githubusercontent.com/apache/airflow/constraints-$ver/constraints-3.10.txt" -o "$AFH/constraints.txt.tmp"
  grep -q '^apache-airflow-providers-standard==' "$AFH/constraints.txt.tmp"
  mv "$AFH/constraints.txt.tmp" "$AFH/constraints.txt"
fi
python3 -m venv "$VENV"
"$VENV/bin/pip" install --no-cache-dir --timeout 60 --retries 3 --index-url https://mirrors.huaweicloud.com/repository/pypi/simple "apache-airflow==$ver" apache-airflow-providers-standard --constraint "$AFH/constraints.txt"
"$VENV/bin/pip" check
"$VENV/bin/pip" freeze > "$AFH/requirements.lock"
[[ $(df -Pk / | awk 'NR==2 {print $4}') -ge $((6*1024*1024)) ]] || { echo '[STOP] Need 6 GiB free after installation'; exit 1; }
bash scripts/af.sh version
bash scripts/af.sh db migrate
# Local MySQL account: SELECT only. Do not store sudo or root database passwords.
sudo -v
if [[ ! -e "$AFH/mysql.cnf" ]]; then
 [[ $(sudo mysql -NBe "SELECT COUNT(*) FROM mysql.user WHERE User='bike_airflow_monitor' AND Host='localhost'") == 0 ]] || { echo '[STOP] Monitor account exists but config missing'; exit 1; }
 python3 - "$AFH" <<'PY'
from pathlib import Path
import secrets,sys
p=Path(sys.argv[1]); password=secrets.token_hex(24)
(p/'mysql.cnf').write_text('[client]\nuser=bike_airflow_monitor\npassword='+password+'\nprotocol=socket\n')
(p/'create_monitor.tmp.sql').write_text("CREATE USER 'bike_airflow_monitor'@'localhost' IDENTIFIED BY '"+password+"';\nGRANT SELECT ON bike_dw.* TO 'bike_airflow_monitor'@'localhost';\n")
PY
 sudo mysql < "$AFH/create_monitor.tmp.sql"
 rm -f "$AFH/create_monitor.tmp.sql"
fi
chmod 600 "$AFH/mysql.cnf"
/usr/bin/mysql --defaults-extra-file="$AFH/mysql.cnf" -NBe 'SELECT COUNT(*) FROM bike_dw.rt_station_latest'
echo '[SUCCESS] Airflow environment and read-only monitoring account ready'
