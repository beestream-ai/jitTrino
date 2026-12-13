# jitTrino

**TPC-H q1, q3, q6, q12 and q14 run 6-17x faster than Trino's Iceberg connector on one RTX 4090 (q3 at SF10; the others at SF10 and SF30), with the same answers, from plain SQL and no changes to Trino.**

Trino's Iceberg connector, with filtered aggregations and joins answered on an NVIDIA GPU through
[TornadoVM](https://github.com/beehive-lab/TornadoVM) and RAPIDS libcudf.

The `jit` connector is Trino's own Iceberg connector, created from the catalog's properties. It takes
over four planner operations:

- **`applyFilter`** for predicates on null-free numeric, date and string columns: ranges, `IN` lists,
  ORs of ranges of one column, prefix `LIKE`, and comparisons of two columns of one type
  (`commitdate < receiptdate`). The connector enforces these itself. The device holds a string as its
  first 8 bytes, packed into a long, and its length; against a bound of up to 8 bytes with no zero
  byte, that decides every comparison exactly, for strings of any length (`shipinstruct = 'NONE'`,
  `LIKE 'DELIVER%'`).
- **`applyProjection`** for products of affine factors of DOUBLE columns, such as
  `extendedprice * (1 - discount) * (1 + tax)`.
- **`applyAggregation`** for `sum`, `avg`, `count`, `min` and `max` (of numbers and dates; of a
  bigint when its manifest range is within 2^53), grouped by up to four columns. Groups of few
  values -- strings with small dictionaries, and numbers or dates whose range, from the manifests and
  the query's own bounds, spans few values -- add up in per-thread accumulators on the device; other
  groups go through cuDF's group-by.
- **`applyJoin`** for inner joins on one equality of integer columns, when one side's keys are
  unique (checked once on the device) and Trino estimates at most 8M joined rows. The device filters
  both sides with their predicates, joins, and computes the projections Trino pushes onto the join:
  products of affine factors, and tests of one column against constants (comparisons, `IN`, `LIKE`
  prefixes, and their `AND`, `OR` and `NOT`), which come back as BOOLEAN columns. Trino computes what
  it cannot push, such as `CASE`, over the joined rows. TPC-H q12 and q14 run this way. One side of a
  join may itself be a join whose key is unique among its rows (TPC-H q3: lineitem probes orders
  joined with customer): the inner join runs first and its rows go up to the device as the build.
  Without Trino's estimate of a join's rows, it is taken when the larger side has at most 64M.

A pushed-down aggregation becomes one split, which the GPU answers from columns it keeps resident
across queries. Everything else is the Iceberg connector's own code and runs at its speed: other
queries, writes, time travel, metadata tables, and tables with delete files. When this connector
claimed a predicate but the aggregation was not pushed down, it filters the rows of Iceberg's scan
itself.

Upstream, the connector is proposed to Trino as trinodb/trino#32191. The class-path hook it needs is
trinodb/trino#32190.

## Results

TPC-H lineitem, written by Trino into Iceberg (Parquet, zstd). The `jit` and `iceberg` catalogs read
the same tables on the same server: Trino 484, single node, 32-core host, RTX 4090, JDK 25, TornadoVM
8.1.0. Times are warm: best of 5 runs after one warm-up, one query at a time. The answers are the
same, with numbers equal to within 1e-9 relative, since sums in a different order differ in the last
digits.

| Scale | Query | jit | iceberg | Speed-up |
|---|---|---:|---:|---:|
| SF10 (60M rows) | q1 | 0.032-0.068 s | 0.415-0.423 s | 6-13x |
| SF10 | q6 | 0.020-0.031 s | 0.168-0.211 s | 7-8x |
| SF30 (180M rows) | q1 | 0.061 s | 0.973 s | 16x |
| SF30 | q6 | 0.034 s | 0.494 s | 14.5x |
| SF10, part SF10 | q14 | 0.034-0.055 s | 0.436-0.483 s | 9-13x |
| SF30, part SF30 | q14 | 0.053 s | 0.919-0.933 s | 17x |
| SF10, orders SF10 | q12 | 0.053-0.059 s | 0.342-0.392 s | 6.5x |
| SF30, orders SF30 | q12 | 0.083 s | 0.726 s | 8.7x |
| SF10, orders and customer SF10 | q3 | 0.064-0.080 s | 0.725-0.797 s | 10-11x |
| SF30, orders and customer SF30 | q3 | 1.886 s | 1.893 s | 1.0x (stays with Trino) |

Ranges are the best of 5 in two passes over every query set on 2026-11-18, SF10 sets first and then
SF30. At SF30, q3 stays with Trino: its filtered lineitem side is estimated at about 97M rows,
above the 64M bound. The device keeps up to three joins and one aggregation table resident; when
memory runs out (on the device, or the JVM's direct memory, where TornadoVM's arrays live), the
engine frees the other resident tables and retries.

`min` and `max` (`bench/minmax.sql`, SF10): 4-9x, such as `linenumber, min(receiptdate),
max(commitdate), avg(tax) GROUP BY linenumber` at 0.037 s against 0.218 s.

Joins of other shapes, SF10 (`bench/join.sql`, all answers the same):
`count(*)` and `sum` over the join 6-18x, raw columns of both tables under `ORDER BY ... LIMIT` 7x,
grouped by a part column 7-10x, and no matching rows at parity.

Filters beyond a single range, SF10 (`bench/predicates.sql`, best of 5):

| Query | jit | iceberg | Speed-up |
|---|---:|---:|---:|
| `count(*), sum(extendedprice) WHERE shipmode = 'SHIP'` | 0.023 s | 0.131 s | 5.7x |
| `returnflag, sum(quantity) WHERE shipmode IN ('MAIL', 'SHIP') AND shipdate in 1994 GROUP BY returnflag` | 0.032 s | 0.130 s | 4.1x |
| `count(*), sum(extendedprice * (1 - discount)) WHERE shipinstruct LIKE 'DELIVER%'` | 0.024 s | 0.162 s | 6.8x |
| `count(*), avg(discount) WHERE quantity IN (1, 7, 13, 49)` | 0.020 s | 0.121 s | 6.1x |
| `count(*), sum(quantity) WHERE shipdate < '1992-06-01' OR shipdate >= '1998-09-01'` | 0.020 s | 0.093 s | 4.7x |
| `linestatus, count(*) WHERE orderkey BETWEEN 1e6 AND 2e6 OR orderkey > 59e6 GROUP BY linestatus` | 0.025 s | 0.101 s | 4.0x |

Queries the device does not take run on the Iceberg connector: `LIKE` other than a
prefix, `approx_distinct`, string group keys longer than 8 bytes, string columns of more than 2 GB,
and tables with delete files (`bench/fallback.sql`, `bench/edge.sql`, `bench/del.sql`); and joins
whose probe side (the table without unique keys) returns strings longer than 8 bytes. Most run at
its speed. A scan that is not aggregated, such as `ORDER BY ... LIMIT`, under predicates this
connector claimed is filtered by this connector on the CPU, which is up to about 20% slower than
Trino's compiled filter (0.19 s against 0.16 s for `bench/fallback.sql`'s second query).
The first query of a table also loads its columns onto the device, which takes about a second at
SF10.

### How the join runs

The split follows [flink-jitsql](https://github.com/beestream-ai/flink-jitsql)'s GPU join. When the
two tables load, cuDF orders the build side's keys (`sortedOrderLongs`), once. For each query, one
TornadoVM kernel filters each probe row and binary-searches its key among them. cuDF compacts the
matches (`selectedIndices`), and a second kernel computes each matched pair's outputs. Only the
matched rows of each output come back, with one partial copy each
(`transferToHost(new DataRange(out).withOffset(o * cap).withSize(rows))`; no copy when nothing
matched, since a size of 0 copies the whole array). A string of the build table longer than 8
bytes comes back by build row from a host copy of its column, read once.

Since the connector, not Trino, enforces the predicates it claims, it scales the table's row
count by them in `getTableStatistics`, using column ranges from the Iceberg manifests. Without
this, Trino would estimate the whole table and decline the join.

## How to run it

The steps below take a Linux x86_64 machine with an NVIDIA GPU from nothing to the results above.
They were checked with NVIDIA driver 610 (CUDA 13) and an RTX 4090. Each step names what it needs
from the ones before it.

### 1. Prerequisites

- **NVIDIA GPU and driver:** `nvidia-smi` must work, and the driver must support CUDA 13.
- **JDK 25** for Trino 484, for example `sdk install java 25.0.2-open`.
- **Maven 3.9+** and **Python 3** (for downloading the libcudf wheels).
- **About 5 GB of disk** for Trino and libcudf, plus the data: about 1.5 GB at SF10, 4.5 GB at SF30.

### 2. TornadoVM

Install the TornadoVM 8.1.0 SDK for JDK 22+ with CUDA:

```bash
sdk install tornadovm 8.1.0-jdk22plus-cuda
export JITTRINO_TORNADOVM_HOME=$HOME/.sdkman/candidates/tornadovm/8.1.0-jdk22plus-cuda
ls $JITTRINO_TORNADOVM_HOME/lib/libtornado-cudf.so     # the cuDF tasks ship with the SDK
```

Point at the versioned directory, not at SDKMAN's `current`, which follows whatever was installed
last. The scripts read `JITTRINO_TORNADOVM_HOME`; if it is unset, they use the path above.

### 3. libcudf

```bash
source scripts/cudf-env.sh            # installs libcudf-cu13 26.08 into ~/.jittrino/cudf, once
```

The script downloads the RAPIDS wheels from `pypi.nvidia.com` and unpacks them; it installs nothing
else. It puts the libraries on `LD_LIBRARY_PATH` of the current shell, and writes their directories
to `~/.jittrino/cudf/ld_library_path`, where `scripts/deploy.sh` reads them.

### 4. A Trino 484 server

```bash
scripts/setup-trino.sh ~/jittrino-env 24G
```

This downloads Trino 484 and its JDBC driver into `~/jittrino-env`. It configures a single-node server
on port 8085 with a 24 GB heap, and two catalogs over one Iceberg warehouse in
`~/jittrino-env/warehouse`:
- `tpch`, the TPC-H data generator;
- `iceberg`, the stock Iceberg connector with a local file metastore.

### 5. Build and deploy jitTrino

```bash
(cd engine && mvn -q package)         # the device engine: TornadoVM kernels and cuDF tasks
(cd plugin && mvn -q package)         # the Trino connector
scripts/deploy.sh ~/jittrino-env/trino-server-484 ~/jittrino-env/warehouse    # DEVICE_MEMORY=... to override
```

`scripts/deploy.sh` installs the connector and restarts the server. It does the following:

- **`plugin/jit/`:** the stock Iceberg plugin's jars, plus `trino-jit-*.jar`. It drops
  `trino-iceberg-*-services.jar`, which would register the `iceberg` connector a second time.
- **`lib/`:** `trino-jit-engine-*.jar`. A plugin's class loader cannot see TornadoVM, so the engine
  sits on the server's class path, and the connector reaches it through JDK types.
- **`etc/jvm.config`:** appends TornadoVM's argument file and the GPU memory TornadoVM may use:
  ```
  @/path/to/tornadovm-8.1.0-jdk22plus-cuda/tornado-argfile
  -Dtornado.device.memory=13GB
  ```
  `DEVICE_MEMORY` defaults to the smaller of 20 GB and 55% of the heap (13 GB with the 24 GB heap above); see
  Troubleshooting for why.
- **`etc/catalog/jit.properties`:** the `iceberg` catalog's properties with `connector.name=jit`,
  plus `jit.warehouse`, the directory the device reads data files from.
- **Restart:** restarts the server with `JAVA_HOME` set to JDK 25 and `LD_LIBRARY_PATH` holding
  libcudf.

When the script prints the server's `/v1/info` with `"starting":false`, the server is up.

### 6. Load TPC-H data

```bash
scripts/load-tpch.sh ~/jittrino-env 10        # iceberg.tpch.lineitem_sf10, 60M rows, about 30 s
scripts/load-tpch.sh ~/jittrino-env 30        # optional: lineitem_sf30, 180M rows
```

Trino's `tpch` connector names columns without the `l_` prefix and makes prices DOUBLE.

### 7. Run queries

Any JDBC client works. `bench/Q.java` is a small runner that prints rows and times, with
`-Drepeat=N` to run each query N times:

```bash
cd bench
java -Durl="jdbc:trino://127.0.0.1:8085/jit/tpch?user=me" -Drepeat=3 \
     -cp ~/jittrino-env/trino-jdbc-484.jar Q.java "$(cat q1.sql)"
```

`EXPLAIN` shows where a query runs. A pushed-down aggregation is a table scan of a `JitTableHandle`
whose `aggregation` is set:

```bash
java -Durl="jdbc:trino://127.0.0.1:8085/jit/tpch?user=me" -cp ~/jittrino-env/trino-jdbc-484.jar \
     Q.java "EXPLAIN $(cat q6.sql)"
```

### 8. Compare with the Iceberg connector

`bench/compare.sh` runs every query of a file on both catalogs. It checks that the rows are the
same, with numbers equal to within 1e-9 relative, and reports the warm times. In the file, `@T`
stands for the table:

```bash
bench/compare.sh bench/tpch.sql lineitem_sf10        # q1, q6
bench/compare.sh bench/fallback.sql lineitem_sf10    # queries that stay with Iceberg
bench/compare.sh bench/edge.sql lineitem_sf10        # group-key shapes, long strings
REPEAT=5 bench/compare.sh bench/tpch.sql lineitem_sf30
```

The script reads the JDBC jar from `env/trino-jdbc-484.jar`, next to `bench/`. Link it once:
`ln -s ~/jittrino-env env`.

## With TornadoVM shared with plugins (trinodb/trino#32190)

The hook PR adds a `plugin.shared-packages` server property. On a Trino that has it, the engine can
ship inside the plugin, and the server's `lib/` stays untouched:

1. **Engine jar:** copy `trino-jit-engine-*.jar` to `plugin/jit/` instead of `lib/`.
2. **Server property:** add to `etc/config.properties`:
   ```properties
   plugin.shared-packages=uk.ac.manchester.tornado.
   ```

The connector looks for the engine in its own class loader first. Stock Trino 484 refuses the
property, so use the `lib/` layout of step 5 there.

## Troubleshooting

- **`Connector 'iceberg' is already registered` at startup:** `plugin/jit/` still holds
  `trino-iceberg-*-services.jar`. Run `scripts/deploy.sh` again, or delete that jar.
- **`Invalid memory configuration ... cannot be larger than the available heap memory`:**
  `query.max-memory-per-node` plus the heap headroom (30% of the heap) exceeds `-Xmx`. Lower the
  former in `etc/config.properties`.
- **Every query runs at the Iceberg connector's speed:**
  - Check the server log, `node/var/log/server.log`, for `stays with Iceberg`. It gives the reason.
  - Check that `jvm.config` names the TornadoVM argument file.
  - Check that the server's `LD_LIBRARY_PATH` holds libcudf.
- **`TornadoVM ... Recover option disabled` or `CUDA_ERROR_*` in a query error:** the GPU failed,
  for example out of memory. Restart the server, and lower `DEVICE_MEMORY` or use a smaller table.
  The device keeps one table resident at a time.
- **`Cannot reserve N bytes of direct buffer memory` in a query error:** the engine keeps a host copy of the
  tables it holds on the GPU, in JVM direct memory, which is capped at the heap size unless
  `-XX:MaxDirectMemorySize` is set. Keep `DEVICE_MEMORY` well below that cap: `scripts/deploy.sh` defaults it to at
  most 55% of the heap and warns above that. On an L40S with a 36 GB heap, 35 GB of device memory failed q12 at
  SF30 after SF10 had run in the same server; 20 GB passed every query.
- **`TORNADOVM_HOME` points at an old SDK:** SDKMAN's `current` follows the last install. Set
  `JITTRINO_TORNADOVM_HOME` to the versioned 8.1.0 directory.

## Limits

- **Local files only:** the Iceberg warehouse must be on the server's file system.
- **One resident table:** the device keeps one table at a time, with the columns its queries used.
  A query on another table loads that one instead.
- **Supported shapes:**
  - group keys: INT, BIGINT, DATE, and strings of up to 8 bytes;
  - values: DOUBLE;
  - predicates: one range per column.
- **DECIMAL columns are not taken.** TPC-H data from Trino's `tpch` connector defaults to DOUBLE.
- **Single-node:** measured on a single-node server.
