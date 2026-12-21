#!/bin/bash
set -euo pipefail
cd "$(dirname "$(realpath "$0")")/../../deploy/realtime/packages"
for spec in 'kafka/3.9.2/kafka_2.13-3.9.2.tgz' 'flink/flink-1.20.3/flink-1.20.3-bin-scala_2.12.tgz'; do
  f=${spec##*/}
  curl -fLsS --retry 2 --connect-timeout 15 --max-time 90 "https://archive.apache.org/dist/$spec.sha512" -o "$f.sha512"
  digest=$(sed 's/^[^:]*: //' "$f.sha512" | tr -d '[:space:]' | grep -Eo '[[:xdigit:]]{128}' | head -n1)
    echo "[CHECK] SHA512: $f" 
  printf '%s  %s\n' "$digest" "$f" | sha512sum -c -
done
jar=flink-sql-connector-kafka-3.3.0-1.20.jar
path=org/apache/flink/flink-sql-connector-kafka/3.3.0-1.20/$jar
curl -fLsS --retry 2 --connect-timeout 15 --max-time 180 "https://maven.aliyun.com/repository/central/$path" -o "$jar.tmp"
curl -fLsS --retry 2 --connect-timeout 15 --max-time 90 "https://repo.maven.apache.org/maven2/$path.sha1" -o "$jar.sha1"
digest=$(grep -Eo '[[:xdigit:]]{40}' "$jar.sha1" | head -n1)
printf '%s  %s\n' "$digest" "$jar.tmp" | sha1sum -c -
mv "$jar.tmp" "$jar"
echo '[SUCCESS] Packages verified'
