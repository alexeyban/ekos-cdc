#!/usr/bin/env bash
# Downloads the Oracle JDBC driver Debezium's Oracle connector needs (Oracle Free Use Terms; not committed).
set -euo pipefail
cd "$(dirname "$0")/.."
v=23.26.4.0.0
sha=$(curl -fsS "https://repo1.maven.org/maven2/com/oracle/database/jdbc/ojdbc11/$v/ojdbc11-$v.jar.sha1")
mkdir -p .cache
[[ -f .cache/ojdbc11.jar ]] && [[ "$(sha1sum .cache/ojdbc11.jar | cut -d' ' -f1)" == "$sha" ]] && { echo "ojdbc11 $v present"; exit 0; }
curl -fsSL -o .cache/ojdbc11.jar "https://repo1.maven.org/maven2/com/oracle/database/jdbc/ojdbc11/$v/ojdbc11-$v.jar"
[[ "$(sha1sum .cache/ojdbc11.jar | cut -d' ' -f1)" == "$sha" ]] || { echo "checksum mismatch"; exit 1; }
echo "ojdbc11 $v downloaded"
