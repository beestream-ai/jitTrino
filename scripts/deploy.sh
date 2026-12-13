#!/usr/bin/env bash
# Installs trino-jit into a Trino server and restarts it:
#   plugin/jit            the connector, with the Iceberg plugin's jars (plugin class loader)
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
CUDF_LD=${CUDF_LD:-$(cat "${CUDF_DIR:-$HOME/.jittrino/cudf}/ld_library_path")}

rm -rf "$SERVER/plugin/jit"
mkdir -p "$SERVER/plugin/jit"
# The Iceberg plugin's own jars, then this connector: it creates and wraps Trino's Iceberg connector.
cp "$SERVER"/plugin/iceberg/*.jar "$SERVER/plugin/jit/"
# Trino finds plugins by service file: without the Iceberg plugin's, this copy does not register
# "iceberg" again. (It is its own jar, holding nothing else.)
rm -f "$SERVER"/plugin/jit/trino-iceberg-*-services.jar
cp plugin/target/trino-jit-*.jar "$SERVER/plugin/jit/"
cp engine/target/trino-jit-engine-*.jar "$SERVER/lib/"
# The iceberg catalog's properties, so both catalogs see the same tables, plus the warehouse the
# device engine reads files from.
sed 's/^connector.name=.*/connector.name=jit/' "$SERVER/etc/catalog/iceberg.properties" > "$SERVER/etc/catalog/jit.properties"
printf 'jit.warehouse=%s\n' "$WAREHOUSE" >> "$SERVER/etc/catalog/jit.properties"
# The engine keeps a host copy of what it holds on the GPU, in JVM direct memory, whose limit is the heap size
# unless -XX:MaxDirectMemorySize says otherwise. A GPU budget close to that limit runs the host out first
# ("Cannot reserve N bytes of direct buffer memory"): on an L40S with a 36 GB heap, 35 GB of device memory failed
# TPC-H q12 at SF30 after SF10 had run, and 20 GB passed every query. The default budget is therefore at most 55%
# of the heap; a larger DEVICE_MEMORY is kept, with a warning.
gb() {   # 24G, 24g, 24GB, 24576m, 24576MB -> whole GB
  local v=${1^^}; v=${v%B}
  case "$v" in *G) echo "${v%G}" ;; *M) echo $(( ${v%M} / 1024 )) ;; *T) echo $(( ${v%T} * 1024 )) ;; *) echo $(( v / 1073741824 )) ;; esac
}
HEAP_GB=$(gb "$(sed -n 's/^-Xmx//p' "$SERVER/etc/jvm.config" | tail -1)")
DIRECT_GB=$(sed -n 's/^-XX:MaxDirectMemorySize=//p' "$SERVER/etc/jvm.config" | tail -1)
DIRECT_GB=${DIRECT_GB:+$(gb "$DIRECT_GB")}
LIMIT_GB=${DIRECT_GB:-$HEAP_GB}
SAFE_GB=$(( LIMIT_GB * 55 / 100 ))
if [[ -z "${DEVICE_MEMORY:-}" ]]; then
  DEVICE_MEMORY="$(( SAFE_GB < 20 ? SAFE_GB : 20 ))GB"
elif (( $(gb "$DEVICE_MEMORY") > SAFE_GB )); then
  echo "warning: DEVICE_MEMORY=$DEVICE_MEMORY is more than 55% of the JVM's direct-memory limit (${LIMIT_GB} GB);" \
       "queries may fail with 'Cannot reserve ... bytes of direct buffer memory'. Lower it, or raise" \
       "-XX:MaxDirectMemorySize (and the host's memory with it)." >&2
fi
sed -i '/tornado-argfile\|tornado.device.memory/d' "$SERVER/etc/jvm.config"
printf '@%s/tornado-argfile\n-Dtornado.device.memory=%s\n' "$TORNADOVM_HOME" "$DEVICE_MEMORY" >> "$SERVER/etc/jvm.config"

export JAVA_HOME PATH="$JAVA_HOME/bin:$PATH" LD_LIBRARY_PATH="$CUDF_LD:${LD_LIBRARY_PATH:-}"
export TORNADOVM_HOME TORNADO_SDK=$TORNADOVM_HOME
"$SERVER/bin/launcher" restart >/dev/null
for _ in $(seq 1 60); do
  curl -s localhost:8085/v1/info | grep -q '"starting":false' && break
  sleep 2
done
curl -s localhost:8085/v1/info; echo
