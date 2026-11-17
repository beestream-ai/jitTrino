#!/usr/bin/env bash
# Writes TPC-H lineitem at a scale factor into the iceberg catalog, as tpch.lineitem_sf<scale>
# (Parquet, zstd), through a running server.
# usage: scripts/load-tpch.sh <trino dir from setup-trino.sh> <scale, e.g. 10>
set -euo pipefail
cd "$(dirname "$0")/../bench"
DIR=$(realpath "$1")
SCALE=$2
JAVA=${JITTRINO_JAVA_HOME:-$HOME/.sdkman/candidates/java/25.0.2-open}/bin/java
"$JAVA" -cp "$DIR/trino-jdbc-484.jar" Q.java \
    "CREATE SCHEMA IF NOT EXISTS iceberg.tpch" \
    "CREATE TABLE IF NOT EXISTS iceberg.tpch.lineitem_sf$SCALE AS SELECT * FROM tpch.sf$SCALE.lineitem" \
    "SELECT count(*) FROM iceberg.tpch.lineitem_sf$SCALE"
