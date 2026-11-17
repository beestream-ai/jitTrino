package ai.beestream.trinojit;

import io.trino.plugin.iceberg.IcebergPlugin;
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.connector.Connector;
import io.trino.spi.connector.ConnectorContext;
import io.trino.spi.connector.ConnectorFactory;
import io.trino.spi.connector.ConnectorPageSource;
import io.trino.spi.connector.ConnectorPageSourceProvider;
import io.trino.spi.connector.ConnectorPageSourceProviderFactory;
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
import io.trino.spi.connector.MemoryContext;
import io.trino.spi.connector.SchemaTableName;
import io.trino.spi.function.table.ConnectorTableFunctionHandle;

import java.lang.reflect.InvocationHandler;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

/**
 * Trino's Iceberg connector, with aggregations it can answer on a GPU taken over.
 *
 * <p>The connector is the Iceberg plugin's own, created from the catalog's {@code iceberg.*} and
 * other properties: everything this connector does not take over -- metadata, writes, splits and
 * scans -- is the Iceberg connector's. Of the plan it takes predicates, projections and
 * aggregations (see {@link JitMetadata}); a pushed-down aggregation is one split answered by the
 * device engine, and a scan whose predicates this connector enforces is Iceberg's scan with its
 * pages filtered ({@link FilteringPageSource}).
 */
final class JitConnector implements InvocationHandler {

    private final Connector delegate;
    private final IcebergTables tables;

    private JitConnector(Connector delegate, IcebergTables tables) {
        this.delegate = delegate;
        this.tables = tables;
    }

    @Override
    public Object invoke(Object proxy, Method method, Object[] args) throws Throwable {
        if (method.getDeclaringClass() == Object.class) {
            return switch (method.getName()) {
                case "equals" -> proxy == args[0];
                case "hashCode" -> System.identityHashCode(proxy);
                default -> "JitConnector(" + delegate + ")";
            };
        }
        int arity = args == null ? 0 : args.length;
        switch (method.getName()) {
            case "getMetadata" -> {
                if (arity == 2) {
                    return JitMetadata.wrap(delegate.getMetadata((ConnectorSession) args[0], (ConnectorTransactionHandle) args[1]), tables);
                }
            }
            case "getSplitManager" -> {
                return new SplitManager(delegate.getSplitManager());
            }
            case "getPageSourceProviderFactory" -> {
                ConnectorPageSourceProviderFactory factory = delegate.getPageSourceProviderFactory();
                return (ConnectorPageSourceProviderFactory) memory -> new PageSourceProvider(factory.createPageSourceProvider(memory), tables);
            }
            case "getPageSourceProvider" -> {
                return new PageSourceProvider(delegate.getPageSourceProvider(), tables);
            }
            default -> {
            }
        }
        try {
            return method.invoke(delegate, args);
        } catch (InvocationTargetException e) {
            throw e.getCause();
        }
    }

    /** A pushed-down aggregation is one split; any other table's splits are Iceberg's. */
    private record SplitManager(ConnectorSplitManager delegate) implements ConnectorSplitManager {
        @Override
        public ConnectorSplitSource getSplits(
                ConnectorTransactionHandle transaction, ConnectorSession session, ConnectorTableHandle table,
                Set<ColumnHandle> columns, Constraint constraint) {
            if (table instanceof JitJoinHandle join) {
                io.trino.plugin.iceberg.IcebergTableHandle probe = (io.trino.plugin.iceberg.IcebergTableHandle) join.probe().base();
                return new FixedSplitSource(new JitSplit(probe.getSchemaTableName().toString(), ""));
            }
            if (table instanceof JitTableHandle jit) {
                if (jit.aggregation().isPresent()) {
                    io.trino.plugin.iceberg.IcebergTableHandle base = (io.trino.plugin.iceberg.IcebergTableHandle) jit.base();
                    return new FixedSplitSource(new JitSplit(base.getSchemaTableName().toString(), ""));
                }
                return delegate.getSplits(transaction, session, jit.base(), sourceColumns(jit, columns), constraint);
            }
            return delegate.getSplits(transaction, session, table, columns, constraint);
        }

        @Override
        public ConnectorSplitSource getSplits(
                ConnectorTransactionHandle transaction, ConnectorSession session, ConnectorTableFunctionHandle function) {
            return delegate.getSplits(transaction, session, function);
        }
    }

    /** The Iceberg columns a scan reads for the requested columns and this connector's predicates. */
    static Set<ColumnHandle> sourceColumns(JitTableHandle jit, java.util.Collection<ColumnHandle> requested) {
        Set<ColumnHandle> read = new LinkedHashSet<>();
        for (ColumnHandle column : requested) {
            if (column instanceof JitColumnHandle own) {
                for (String name : own.factorColumns()) {
                    if (name != null) {
                        read.add(jit.sources().get(name));
                    }
                }
            } else {
                read.add(column);
            }
        }
        for (JitPredicate predicate : jit.predicates()) {
            read.add(jit.sources().get(predicate.column()));
            if (predicate.isColumnComparison()) {
                read.add(jit.sources().get(predicate.other()));
            }
        }
        return read;
    }

    /** The device answers a pushed-down aggregation; Iceberg scans everything else, filtered when needed. */
    private record PageSourceProvider(ConnectorPageSourceProvider delegate, IcebergTables tables) implements ConnectorPageSourceProvider {
        @Override
        public ConnectorPageSource createPageSource(
                ConnectorTransactionHandle transaction, ConnectorSession session, ConnectorSplit split,
                ConnectorTableHandle table, Optional<ConnectorTableCredentials> credentials,
                List<ColumnHandle> columns, DynamicFilter dynamicFilter) {
            return createPageSource(transaction, session, split, table, credentials, columns, dynamicFilter, null);
        }

        @Override
        public ConnectorPageSource createPageSource(
                ConnectorTransactionHandle transaction, ConnectorSession session, ConnectorSplit split,
                ConnectorTableHandle table, Optional<ConnectorTableCredentials> credentials,
                List<ColumnHandle> columns, DynamicFilter dynamicFilter, MemoryContext memory) {
            if (table instanceof JitJoinHandle join) {
                return new JitJoinPageSource(join, tables, columns);
            }
            if (!(table instanceof JitTableHandle jit)) {
                return scan(transaction, session, split, table, credentials, columns, dynamicFilter, memory);
            }
            if (split instanceof JitSplit jitSplit) {
                return new JitPageSource(jit, tables.current(SchemaTableName.schemaTableName(
                        jitSplit.table().substring(0, jitSplit.table().indexOf('.')),
                        jitSplit.table().substring(jitSplit.table().indexOf('.') + 1))), columns);
            }
            List<ColumnHandle> read = new ArrayList<>(sourceColumns(jit, columns));
            ConnectorPageSource scan = scan(transaction, session, split, jit.base(), credentials, read, dynamicFilter, memory);
            return new FilteringPageSource(scan, jit, read, columns);
        }

        /** Iceberg's page source; it implements only the overload with a memory context. */
        private ConnectorPageSource scan(
                ConnectorTransactionHandle transaction, ConnectorSession session, ConnectorSplit split,
                ConnectorTableHandle table, Optional<ConnectorTableCredentials> credentials,
                List<ColumnHandle> columns, DynamicFilter dynamicFilter, MemoryContext memory) {
            return memory == null
                    ? delegate.createPageSource(transaction, session, split, table, credentials, columns, dynamicFilter)
                    : delegate.createPageSource(transaction, session, split, table, credentials, columns, dynamicFilter, memory);
        }
    }

    /** {@code connector.name=jit}: the Iceberg connector's properties, and {@code jit.warehouse}. */
    static final class Factory implements ConnectorFactory {
        @Override
        public String getName() {
            return "jit";
        }

        @Override
        public Connector create(String catalogName, Map<String, String> config, ConnectorContext context) {
            Map<String, String> iceberg = new HashMap<>(config);
            String warehouse = iceberg.remove("jit.warehouse");
            if (warehouse == null) {
                warehouse = config.get("local.location");
            }
            if (warehouse == null) {
                throw new IllegalArgumentException("jit.warehouse (or local.location) is required");
            }
            ConnectorFactory icebergFactory = null;
            for (ConnectorFactory f : new IcebergPlugin().getConnectorFactories()) {
                if (f.getName().equals("iceberg")) {
                    icebergFactory = f;
                }
            }
            if (icebergFactory == null) {
                throw new IllegalStateException("The Iceberg plugin has no iceberg connector");
            }
            Connector delegate = icebergFactory.create(catalogName, iceberg, context);
            return (Connector) Proxy.newProxyInstance(
                    JitConnector.class.getClassLoader(), new Class<?>[] {Connector.class}, new JitConnector(delegate, new IcebergTables(Path.of(warehouse))));
        }
    }
}
