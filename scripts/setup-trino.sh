#!/usr/bin/env bash
# Downloads Trino 484 and its JDBC driver and configures a single-node server with two catalogs over
# one Iceberg warehouse on the local file system: tpch (data generator) and iceberg. scripts/deploy.sh
# then adds the jit catalog.
# usage: scripts/setup-trino.sh <dir> [heap, default 24G]
set -euo pipefail
DIR=$(realpath -m "$1")
HEAP=${2:-24G}
VERSION=484
mkdir -p "$DIR/warehouse" "$DIR/node"
cd "$DIR"
[ -d "trino-server-$VERSION" ] || {
    curl -fsSL -o trino-server.tar.gz "https://repo1.maven.org/maven2/io/trino/trino-server/$VERSION/trino-server-$VERSION.tar.gz"
    tar xzf trino-server.tar.gz && rm trino-server.tar.gz
}
[ -f "trino-jdbc-$VERSION.jar" ] || curl -fsSL -o "trino-jdbc-$VERSION.jar" "https://repo1.maven.org/maven2/io/trino/trino-jdbc/$VERSION/trino-jdbc-$VERSION.jar"
S="trino-server-$VERSION"
mkdir -p "$S/etc/catalog"
cat > "$S/etc/node.properties" <<P
node.environment=jit
node.id=jit-1
node.data-dir=$DIR/node
P
cat > "$S/etc/jvm.config" <<P
-server
-Xmx$HEAP
-XX:InitialRAMPercentage=50
-XX:G1HeapRegionSize=32M
-XX:+ExplicitGCInvokesConcurrent
-XX:+ExitOnOutOfMemoryError
-XX:-OmitStackTraceInFastThrow
-XX:ReservedCodeCacheSize=512M
-XX:PerMethodRecompilationCutoff=10000
-XX:PerBytecodeRecompilationCutoff=10000
-Djdk.attach.allowAttachSelf=true
-Djdk.nio.maxCachedBufferSize=2000000
-Dfile.encoding=UTF-8
-XX:+EnableDynamicAgentLoading
-Djava.net.preferIPv4Stack=true
P
# Query memory plus the server's heap headroom (30% of the heap by default) must fit the heap.
MEMORY=$(( ${HEAP%G} * 55 / 100 ))GB
cat > "$S/etc/config.properties" <<P
coordinator=true
node-scheduler.include-coordinator=true
http-server.http.port=8085
discovery.uri=http://127.0.0.1:8085
query.max-memory=$MEMORY
query.max-memory-per-node=$MEMORY
P
echo "connector.name=tpch" > "$S/etc/catalog/tpch.properties"
cat > "$S/etc/catalog/iceberg.properties" <<P
connector.name=iceberg
iceberg.catalog.type=TESTING_FILE_METASTORE
hive.metastore.catalog.dir=local:///
fs.native-local.enabled=true
local.location=$DIR/warehouse
iceberg.file-format=PARQUET
iceberg.compression-codec=ZSTD
P
echo "Trino $VERSION configured in $DIR/$S; warehouse $DIR/warehouse"
