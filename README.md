# trino-jit

Trino's Iceberg connector, with filtered aggregations answered on an NVIDIA GPU through
[TornadoVM](https://github.com/beehive-lab/TornadoVM) and cuDF.

The `jit` connector is Trino's own Iceberg connector, created from the catalog's properties. It takes
over three planner operations:

- **`applyFilter`** for single-range predicates on null-free numeric and date columns;
- **`applyProjection`** for products of affine factors of DOUBLE columns, such as
  `extendedprice * (1 - discount) * (1 + tax)`;
- **`applyAggregation`** for `sum`, `avg` and `count`, grouped by up to four columns.

A pushed-down aggregation becomes one split that the GPU answers from columns it keeps resident
across queries. Everything else is the Iceberg connector's own code and runs at its speed: other
queries, writes, time travel, metadata tables, and tables with delete files. When this connector
claimed a predicate but the aggregation was not pushed down, it filters the rows of Iceberg's scan
itself.

## Results

TPC-H lineitem, written by Trino into Iceberg (Parquet, zstd). The `jit` and `iceberg` catalogs read
the same tables on the same server (Trino 484, single node, 32-core host, RTX 4090, JDK 25,
TornadoVM 8.1.0). Times are warm: best of 5 runs after one warm-up, one query at a time. The
answers are the same, with numbers equal to within 1e-9 relative, since sums in a different order
differ in the last digits.

| Scale | Query | jit | iceberg | Speed-up |
|---|---|---:|---:|---:|
| SF10 (60M rows) | q1 | 0.042 s | 0.437 s | 10.4x |
| SF10 | q6 | 0.022 s | 0.183 s | 8.3x |
| SF30 (180M rows) | q1 | 0.087 s | 0.993 s | 11.4x |
| SF30 | q6 | 0.038 s | 0.479 s | 12.6x |

Queries the device does not take run at the Iceberg connector's speed, within a few percent:
`ORDER BY ... LIMIT`, `min`/`max`, `IN` lists, `LIKE`, `approx_distinct`, string group keys longer
than 8 bytes, and tables with delete files (`bench/fallback.sql`, `bench/edge.sql`, `bench/del.sql`).
The first query of a table also loads its columns onto the device, which takes about a second at
SF10.

## Setting up TornadoVM and libcudf

These steps were checked on Linux x86_64 with NVIDIA driver 610 and an RTX 4090.

**1. JDK 25 and Trino 484.** Trino 484 needs JDK 25. Unpack `trino-server-484.tar.gz` from Maven
Central (`io.trino:trino-server:484`).

**2. libcudf 26.08 for CUDA 13.** Use the RAPIDS wheels, unpacked into one directory; nothing else
is installed:

```bash
export CUDF_DIR=$HOME/cudf-cu13
mkdir -p $CUDF_DIR/wheels
python3 -m pip download --only-binary=:all: --python-version 3.12 \
    --platform manylinux_2_28_x86_64 --platform manylinux_2_17_x86_64 \
    --extra-index-url https://pypi.nvidia.com -d $CUDF_DIR/wheels "libcudf-cu13==26.8.*"
for w in $CUDF_DIR/wheels/*.whl; do python3 -m zipfile -e "$w" $CUDF_DIR; done
find $CUDF_DIR -name '*.so*' -type f -printf '%h\n' | sort -u | paste -sd: > $CUDF_DIR/ld_library_path
```

**3. The TornadoVM 8.1.0 SDK for JDK 22+ with CUDA.** The released SDK is enough here:

```bash
sdk install tornadovm 8.1.0-jdk22plus-cuda       # SDKMAN
export TORNADOVM_HOME=$HOME/.sdkman/candidates/tornadovm/8.1.0-jdk22plus-cuda
ls $TORNADOVM_HOME/lib/libtornado-cudf.so        # the cuDF tasks are built in
```

Point `TORNADOVM_HOME` at this versioned directory, not at SDKMAN's `current`, which follows the last
install.

## Building and installing

```bash
cd engine && mvn package && cd ..        # the device engine (TornadoVM, cuDF)
cd plugin && mvn package && cd ..        # the Trino connector

JITTRINO_TORNADOVM_HOME=$TORNADOVM_HOME CUDF_LD=$(cat $CUDF_DIR/ld_library_path) \
DEVICE_MEMORY=22GB scripts/deploy.sh /path/to/trino-server-484 /path/to/iceberg/warehouse
```

`scripts/deploy.sh` does the following, which you can also do by hand:

- **`plugin/jit/`**: the Iceberg plugin's jars, without `trino-iceberg-*-services.jar` (else the
  `iceberg` connector is registered twice), plus `trino-jit-*.jar`.
- **`lib/`**: `trino-jit-engine-*.jar`. A plugin's class loader cannot see TornadoVM, so the engine
  sits on the server's class path, and the connector reaches it through JDK types only.
- **`etc/jvm.config`**: TornadoVM's argument file and its device memory, appended:
  ```
  @/path/to/tornadovm-8.1.0-jdk22plus-cuda/tornado-argfile
  -Dtornado.device.memory=22GB
  ```
- **`etc/catalog/jit.properties`**: the `iceberg` catalog's properties with `connector.name=jit`,
  plus `jit.warehouse`, the warehouse directory the device reads data files from.
- **Starting the server**: `bin/launcher restart`, with `LD_LIBRARY_PATH` holding the libcudf
  directories from step 2, and `JAVA_HOME` set to JDK 25.

Then query the `jit` catalog as you would the `iceberg` one:

```sql
SELECT returnflag, linestatus, sum(extendedprice * (1 - discount))
FROM jit.tpch.lineitem
WHERE shipdate <= DATE '1998-09-02'
GROUP BY returnflag, linestatus;
```

`EXPLAIN` shows a pushed-down aggregation as a table scan of a `JitTableHandle` with its
`aggregation` set.

## Checking it

`bench/compare.sh` runs every query of a file on both catalogs, compares the rows, and reports the
warm times:

```bash
bench/compare.sh bench/tpch.sql lineitem_sf10
bench/compare.sh bench/fallback.sql lineitem_sf10
```

## Limits

- Local files only (the Iceberg warehouse on the server's file system).
- One table at a time is resident on the device, with the columns its queries used. A query on
  another table loads that one instead.
- Group keys: INT, BIGINT, DATE, and strings of up to 8 bytes. Values: DOUBLE. Predicates: one range
  per column.
- DECIMAL columns are not taken. TPC-H data generated with Trino's `tpch` connector defaults to
  DOUBLE.
