#!/usr/bin/env bash
# Installs trino-jit into a Trino server and restarts it:
#   plugin/jit            the connector (plugin class loader)
#   lib/                  the engine, on the server's class path, where TornadoVM is visible
#   etc/catalog/jit       a catalog over the Iceberg warehouse of the file metastore
#   etc/jvm.config        TornadoVM's argfile (module path, native access) and device memory
# usage: scripts/deploy.sh <trino-server dir> <warehouse dir>
set -euo pipefail
cd "$(dirname "$0")/.."
SERVER=$1
WAREHOUSE=$2
JAVA_HOME=${JITTRINO_JAVA_HOME:-$HOME/.sdkman/candidates/java/25.0.2-open}
TORNADOVM_HOME=${JITTRINO_TORNADOVM_HOME:-$HOME/.sdkman/candidates/tornadovm/8.1.0-jdk22plus-cuda}
CUDF_LD=${CUDF_LD:-$(cat "$HOME/iceberg-gpu/cudf-root-cu13/ld_library_path")}

rm -rf "$SERVER/plugin/jit"
mkdir -p "$SERVER/plugin/jit"
cp plugin/target/trino-jit-*.jar plugin/target/plugin/jit/*.jar "$SERVER/plugin/jit/"
cp engine/target/trino-jit-engine-*.jar "$SERVER/lib/"
printf 'connector.name=jit\njit.warehouse=%s\n' "$WAREHOUSE" > "$SERVER/etc/catalog/jit.properties"
sed -i '/tornado-argfile\|tornado.device.memory/d' "$SERVER/etc/jvm.config"
printf '@%s/tornado-argfile\n-Dtornado.device.memory=%s\n' "$TORNADOVM_HOME" "${DEVICE_MEMORY:-20GB}" >> "$SERVER/etc/jvm.config"

export JAVA_HOME PATH="$JAVA_HOME/bin:$PATH" LD_LIBRARY_PATH="$CUDF_LD:${LD_LIBRARY_PATH:-}"
export TORNADOVM_HOME TORNADO_SDK=$TORNADOVM_HOME
"$SERVER/bin/launcher" restart >/dev/null
for _ in $(seq 1 60); do
  curl -s localhost:8085/v1/info | grep -q '"starting":false' && break
  sleep 2
done
curl -s localhost:8085/v1/info; echo
