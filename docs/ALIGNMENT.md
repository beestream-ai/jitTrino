# Community alignment: where trino-jit plugs into Trino

Checked 2026-11-16 against trinodb/trino 484, which targets JDK 25 (`project.build.targetJdk` 25,
`air.java.version` 25.0.1).

## Upstream state

- trinodb/trino#8398 "GPU support" (2021) was closed with no discussion. Trino has no accelerator SPI,
  unlike Flink, where beestream-ai/flink adds one.
- trinodb/trino#14237, Project Hummingbird (martint, open): CPU columnar/vectorized evaluation
  (filter, projection, aggregation, join). This is the CPU path trino-jit is measured against.
- trinodb/trino#31568 (open, 2026-10): workload isolation names "specific hardware, such as local NVMe
  or GPUs" as a placement need. GPU workers would be a placement target there; it does not cover
  execution.
- No issue or PR mentions cuDF or an external execution engine.

## Hook used: the connector SPI, no Trino change

Trino already lets a connector take over work through pushdown:

- `ConnectorMetadata.applyFilter`: a `Constraint`, which is a `TupleDomain` plus a `ConnectorExpression`.
- `ConnectorMetadata.applyProjection`: arithmetic such as `l_extendedprice * (1 - l_discount)` arrives
  as a `ConnectorExpression` and becomes a synthetic column.
- `ConnectorMetadata.applyAggregation`: `sum`, `count`, `avg`, `min` and `max` over those columns,
  with grouping sets.

When all three are accepted, the connector's page source returns the aggregated rows, and Trino runs
nothing but the final exchange and output. Trino's JDBC connectors use the same mechanism to push
aggregations into remote databases. The device here plays the remote database's part.

## Design

- **Plugin.** `trino-jit` is a Trino plugin with a connector, `jit`, over Iceberg tables that the
  Iceberg catalog configured for it holds. The plugin classloader isolates its Iceberg and TornadoVM
  jars.
- **Pushdown translation.**
  - Filters become an Iceberg `Expression`.
  - Projections and aggregates become `DeviceValue`s.
  - The execution is jitIceberg's `DeviceMergeOnReadScan.of(table, filter).aggregate(groups, values)`
    (beestream-ai/jitIceberg), the same engine as the Floe GPU merge-on-read scans. Deletes are
    applied there.
- **Fallback.** When a pushdown cannot be expressed, the connector declines it, and Trino plans the
  query normally over a CPU scan of the same table. The results are identical either way, because
  declining is how the SPI already works.
- **First slice.** TPC-H q1 and q6 over Iceberg lineitem, against Trino's own Iceberg connector on the
  same files.

## Not filed

Nothing upstream until there are numbers, and only with the user's yes.
