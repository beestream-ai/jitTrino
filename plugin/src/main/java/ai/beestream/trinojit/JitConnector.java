package ai.beestream.trinojit;

import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.connector.Connector;
import io.trino.spi.connector.ConnectorContext;
import io.trino.spi.connector.ConnectorFactory;
import io.trino.spi.connector.ConnectorMetadata;
import io.trino.spi.connector.ConnectorPageSource;
import io.trino.spi.connector.ConnectorPageSourceProvider;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.connector.ConnectorSplit;
import io.trino.spi.connector.ConnectorSplitManager;
import io.trino.spi.connector.ConnectorSplitSource;
import io.trino.spi.connector.ConnectorTableCredentials;
import io.trino.spi.connector.ConnectorTableHandle;
import io.trino.spi.connector.ConnectorTransactionHandle;
import io.trino.spi.connector.Constraint;
import io.trino.spi.connector.DynamicFilter;
import io.trino.spi.connector.FixedSplitSource;
import io.trino.spi.transaction.IsolationLevel;

import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

/** The {@code jit} connector: Iceberg tables whose aggregations run on a GPU. */
final class JitConnector implements Connector {

    private final IcebergTables tables;

    JitConnector(IcebergTables tables) {
        this.tables = tables;
    }

    @Override
    public ConnectorTransactionHandle beginTransaction(IsolationLevel isolationLevel, boolean readOnly, boolean autoCommit) {
        return JitTransactionHandle.INSTANCE;
    }

    @Override
    public void shutdown() {}

    @Override
    public ConnectorMetadata getMetadata(ConnectorSession session, ConnectorTransactionHandle transaction) {
        return new JitMetadata(tables);
    }

    @Override
    public ConnectorSplitManager getSplitManager() {
        return new ConnectorSplitManager() {
            @Override
            public ConnectorSplitSource getSplits(
                    ConnectorTransactionHandle transaction, ConnectorSession session, ConnectorTableHandle table,
                    Set<ColumnHandle> columns, Constraint constraint) {
                JitTableHandle t = (JitTableHandle) table;
                String name = t.schema() + "." + t.table();
                if (t.aggregation().isPresent()) {
                    return new FixedSplitSource(new JitSplit(name, ""));
                }
                List<JitSplit> splits = new java.util.ArrayList<>();
                for (String file : tables.snapshot(t.metadataLocation()).files()) {
                    splits.add(new JitSplit(name, file));
                }
                return new FixedSplitSource(splits);
            }
        };
    }

    @Override
    public ConnectorPageSourceProvider getPageSourceProvider() {
        return new ConnectorPageSourceProvider() {
            @Override
            public ConnectorPageSource createPageSource(
                    ConnectorTransactionHandle transaction, ConnectorSession session, ConnectorSplit split,
                    ConnectorTableHandle table, Optional<ConnectorTableCredentials> credentials,
                    List<ColumnHandle> columns, DynamicFilter dynamicFilter) {
                JitTableHandle t = (JitTableHandle) table;
                IcebergTables.Snapshot snapshot = tables.snapshot(t.metadataLocation());
                if (t.aggregation().isPresent()) {
                    return new JitPageSource(t, snapshot, columns);
                }
                return new JitScanPageSource(t, snapshot, ((JitSplit) split).file(), columns);
            }
        };
    }

    /** {@code connector.name=jit}; {@code jit.warehouse} is the file metastore's root directory. */
    static final class Factory implements ConnectorFactory {
        @Override
        public String getName() {
            return "jit";
        }

        @Override
        public Connector create(String catalogName, Map<String, String> config, ConnectorContext context) {
            String warehouse = config.get("jit.warehouse");
            if (warehouse == null) {
                throw new IllegalArgumentException("jit.warehouse is required");
            }
            return new JitConnector(new IcebergTables(Path.of(warehouse)));
        }
    }
}
