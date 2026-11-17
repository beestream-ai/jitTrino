package ai.beestream.trinojit;

import io.airlift.slice.Slices;
import io.trino.plugin.iceberg.IcebergTableHandle;
import io.trino.spi.Page;
import io.trino.spi.TrinoException;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.block.IntArrayBlock;
import io.trino.spi.block.LongArrayBlock;
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.connector.ConnectorPageSource;
import io.trino.spi.connector.SourcePage;
import io.trino.spi.type.BigintType;
import io.trino.spi.type.BooleanType;
import io.trino.spi.type.DateType;
import io.trino.spi.type.DoubleType;
import io.trino.spi.type.IntegerType;
import io.trino.spi.type.Type;
import io.trino.spi.type.VarcharType;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static io.trino.spi.StandardErrorCode.NOT_SUPPORTED;

/**
 * The rows of a join the device answers: each matched pair's requested columns, which are columns
 * of either table, products of affine factors, or tests of a column. They come back in pages of at
 * most {@link #PAGE_ROWS} rows.
 */
final class JitJoinPageSource implements ConnectorPageSource {

    private static final io.airlift.log.Logger LOG = io.airlift.log.Logger.get(JitJoinPageSource.class);

    private static final int PAGE_ROWS = 1 << 16;
    private static final int ONE = -1;
    private static final int NONE = -2;

    // output kinds, as the engine's JoinKernels numbers them
    private static final int OUT_VALUE = 0;
    private static final int OUT_FLAG = 1;
    private static final int OUT_LONG = 2;
    private static final int OUT_DOUBLE = 3;
    private static final int OUT_ROW = 4;

    /** Build-side string columns copied to the host, by snapshot and column: offsets and bytes. */
    private static final Map<String, Object[]> STRINGS = java.util.Collections.synchronizedMap(new LinkedHashMap<>(4, 0.75f, true) {
        @Override
        protected boolean removeEldestEntry(Map.Entry<String, Object[]> eldest) {
            return size() > 4;
        }
    });

    private final JitJoinHandle join;
    private final IcebergTables tables;
    private final List<ColumnHandle> requested;
    private List<Page> pages;
    private int next;
    private long readNanos;
    private long memory;

    JitJoinPageSource(JitJoinHandle join, IcebergTables tables, List<ColumnHandle> requested) {
        this.join = join;
        this.tables = tables;
        this.requested = List.copyOf(requested);
    }

    /** One table of the join: the columns the device reads of it, by name, in first-use order. */
    private static final class Side {
        final IcebergTables.Snapshot snapshot;
        final Map<String, JitColumnHandle> byName = new HashMap<>();
        final Map<String, Integer> index = new LinkedHashMap<>();
        final List<int[]> columns = new ArrayList<>();

        Side(IcebergTables.Snapshot snapshot) {
            this.snapshot = snapshot;
            for (JitColumnHandle c : snapshot.columns()) {
                byName.put(c.name(), c);
            }
        }

        int use(String name) {
            return index.computeIfAbsent(name, n -> {
                JitColumnHandle c = byName.get(n);
                if (c == null || c.kind() < 0) {
                    throw new TrinoException(NOT_SUPPORTED, "The device does not hold column " + n);
                }
                columns.add(new int[] {c.fileIndex(), c.kind()});
                return columns.size() - 1;
            });
        }

        boolean isString(String name) {
            return byName.get(name).kind() == Handles.PACKED_STRING;
        }
    }

    private static IcebergTables.Snapshot snapshot(IcebergTables tables, JitTableHandle side) {
        IcebergTableHandle iceberg = (IcebergTableHandle) side.base();
        IcebergTables.Snapshot snapshot = tables.current(iceberg.getSchemaTableName());
        if (snapshot == null || iceberg.getSnapshotId().isEmpty() || iceberg.getSnapshotId().getAsLong() != snapshot.snapshotId()) {
            throw new TrinoException(NOT_SUPPORTED, "Table " + iceberg.getSchemaTableName() + " changed since the query was planned");
        }
        return snapshot;
    }

    private void run() {
        long t0 = System.nanoTime();
        Side probe = new Side(snapshot(tables, join.probe()));
        Side build = new Side(snapshot(tables, join.build()));
        int probeKey = probe.use(join.probeKey());
        int buildKey = build.use(join.buildKey());
        // Every column first, so that a pair's column numbers (probe, then build) are known.
        for (JitPredicate p : join.probe().predicates()) {
            probe.use(p.column());
            if (p.isColumnComparison()) {
                probe.use(p.other());
            }
        }
        for (JitPredicate p : join.build().predicates()) {
            build.use(p.column());
            if (p.isColumnComparison()) {
                build.use(p.other());
            }
        }
        for (ColumnHandle handle : requested) {
            JitColumnHandle c = (JitColumnHandle) handle;
            List<String> names = new ArrayList<>();
            if (c.fromTable()) {
                names.add(c.name());
            } else if (c.expression().orElseThrow().isTest()) {
                c.expression().get().test().forEach(p -> names.add(p.column()));
            } else {
                c.factorColumns().stream().filter(n -> n != null).forEach(names::add);
            }
            for (String name : names) {
                if (name.startsWith(JitJoinHandle.PROBE)) {
                    probe.use(name.substring(JitJoinHandle.PROBE.length()));
                } else {
                    build.use(name.substring(JitJoinHandle.BUILD.length()));
                }
            }
        }
        int nP = probe.columns.size();
        java.util.function.ToIntFunction<String> pair = name -> name.startsWith(JitJoinHandle.PROBE)
                ? probe.index.get(name.substring(JitJoinHandle.PROBE.length()))
                : nP + build.index.get(name.substring(JitJoinHandle.BUILD.length()));

        List<Integer> outputs = new ArrayList<>();
        List<Integer> factorCols = new ArrayList<>();
        List<Double> a = new ArrayList<>();
        List<Double> b = new ArrayList<>();
        List<Integer> flags = new ArrayList<>();
        List<Double> flagConstants = new ArrayList<>();
        List<Long> flagBits = new ArrayList<>();
        int values = 0;
        for (ColumnHandle handle : requested) {
            JitColumnHandle c = (JitColumnHandle) handle;
            if (c.fromTable()) {
                outputs.add(c.type() instanceof DoubleType ? OUT_DOUBLE : OUT_LONG);
                outputs.add(pair.applyAsInt(c.name()));
                outputs.add(0);
            } else if (c.expression().orElseThrow().isTest()) {
                int from = flagConstants.size();
                for (JitPredicate p : c.expression().get().test()) {
                    flags.add(pair.applyAsInt(p.column()));
                    flags.add(p.op());
                    flags.add(p.group());
                    flagConstants.add(p.constant());
                    flagBits.add(p.bits());
                }
                outputs.add(OUT_FLAG);
                outputs.add(from);
                outputs.add(flagConstants.size());
            } else {
                int f = 0;
                for (; f < c.factorColumns().size(); f++) {
                    String col = c.factorColumns().get(f);
                    factorCols.add(col == null ? ONE : pair.applyAsInt(col));
                    a.add(c.factorA().get(f));
                    b.add(c.factorB().get(f));
                }
                for (; f < JitMetadata.FACTORS; f++) {
                    factorCols.add(NONE);
                    a.add(0.0);
                    b.add(0.0);
                }
                outputs.add(OUT_VALUE);
                outputs.add(values++);
                outputs.add(0);
            }
        }

        // A build-side string column also brings each pair's build row, for values longer than 8 bytes.
        int rowOutput = -1;
        for (ColumnHandle handle : requested) {
            JitColumnHandle c = (JitColumnHandle) handle;
            if (c.fromTable() && c.type() instanceof VarcharType && c.name().startsWith(JitJoinHandle.BUILD) && rowOutput < 0) {
                rowOutput = outputs.size() / 3;
                outputs.add(OUT_ROW);
                outputs.add(0);
                outputs.add(0);
            }
        }

        Map<String, Object> request = new HashMap<>();
        request.put("op", "join");
        putSide(request, "probe", probe, probeKey, join.probe().predicates());
        putSide(request, "build", build, buildKey, join.build().predicates());
        request.put("chars", Math.max(probe.snapshot.rows(), build.snapshot.rows()) * 2 + (1 << 20));
        request.put("outputs", ints(outputs));
        request.put("factors", ints(factorCols));
        request.put("a", a.stream().mapToDouble(Double::doubleValue).toArray());
        request.put("b", b.stream().mapToDouble(Double::doubleValue).toArray());
        request.put("flags", ints(flags));
        request.put("flagConstants", flagConstants.stream().mapToDouble(Double::doubleValue).toArray());
        request.put("flagBits", flagBits.stream().mapToLong(Long::longValue).toArray());
        Map<String, Object> reply = EngineBridge.engine().apply(request);
        int rows = (Integer) reply.get("rows");
        double[][] doubles = (double[][]) reply.get("doubles");
        long[][] longs = (long[][]) reply.get("longs");
        boolean[] fits = (boolean[]) reply.get("fits");

        // A string column comes back packed: whole when every value of it fits, else, on the build
        // side, from the column's bytes on the host at each pair's build row.
        Object[][] whole = new Object[requested.size()][];
        for (int o = 0; o < requested.size(); o++) {
            JitColumnHandle c = (JitColumnHandle) requested.get(o);
            if (c.fromTable() && c.type() instanceof VarcharType && !fits[o]) {
                String base = c.name().substring(2);
                if (c.name().startsWith(JitJoinHandle.PROBE) || rowOutput < 0) {
                    throw new TrinoException(NOT_SUPPORTED, "Probe column " + base + " has strings longer than 8 bytes");
                }
                whole[o] = strings(build.snapshot, build.byName.get(base));
            }
        }
        pages = new ArrayList<>();
        for (int start = 0; start < rows; start += PAGE_ROWS) {
            int n = Math.min(PAGE_ROWS, rows - start);
            Block[] blocks = new Block[requested.size()];
            for (int o = 0; o < blocks.length; o++) {
                JitColumnHandle c = (JitColumnHandle) requested.get(o);
                blocks[o] = whole[o] != null
                        ? wholeStrings((int[]) whole[o][0], (byte[]) whole[o][1], longs[rowOutput], start, n)
                        : block(c.type(), doubles[o], longs[o], start, n);
            }
            Page page = new Page(n, blocks);
            memory += page.getRetainedSizeInBytes();
            pages.add(page);
        }
        readNanos = System.nanoTime() - t0;
    }

    /** A build-side string column on the host, read once per snapshot. */
    private static Object[] strings(IcebergTables.Snapshot snapshot, JitColumnHandle column) {
        return STRINGS.computeIfAbsent(snapshot.metadataLocation() + "#" + column.name(), key -> {
            Map<String, Object> request = new HashMap<>();
            request.put("op", "strings");
            request.put("files", snapshot.files());
            request.put("rows", snapshot.rows());
            request.put("column", column.fileIndex());
            request.put("chars", snapshot.rows() * 16 + (1 << 20));
            Map<String, Object> reply = EngineBridge.engine().apply(request);
            return new Object[] {reply.get("offsets"), reply.get("bytes")};
        });
    }

    /** Rows {@code [start, start + n)} of a string column taken whole at each pair's build row. */
    private static Block wholeStrings(int[] offsets, byte[] bytes, long[] rows, int start, int n) {
        BlockBuilder builder = VarcharType.VARCHAR.createBlockBuilder(null, n);
        for (int k = start; k < start + n; k++) {
            int d = (int) rows[k];
            VarcharType.VARCHAR.writeSlice(builder, Slices.wrappedBuffer(bytes, offsets[d], offsets[d + 1] - offsets[d]));
        }
        return builder.build();
    }

    /** Rows {@code [start, start + n)} of an output as a block of its type, from the arrays directly. */
    private static Block block(Type type, double[] doubles, long[] longs, int start, int n) {
        if (type instanceof DoubleType) {
            long[] bits = new long[n];
            for (int k = 0; k < n; k++) {
                bits[k] = Double.doubleToRawLongBits(doubles[start + k]);
            }
            return new LongArrayBlock(n, Optional.empty(), bits);
        }
        if (type instanceof BooleanType) {
            BlockBuilder builder = type.createBlockBuilder(null, n);
            for (int k = start; k < start + n; k++) {
                type.writeBoolean(builder, longs[k] == 1);
            }
            return builder.build();
        }
        if (type instanceof BigintType) {
            return new LongArrayBlock(n, Optional.empty(), java.util.Arrays.copyOfRange(longs, start, start + n));
        }
        if (type instanceof IntegerType || type instanceof DateType) {
            int[] values = new int[n];
            for (int k = 0; k < n; k++) {
                values[k] = (int) longs[start + k];
            }
            return new IntArrayBlock(n, Optional.empty(), values);
        }
        BlockBuilder builder = type.createBlockBuilder(null, n);
        for (int k = start; k < start + n; k++) {
            if (type instanceof VarcharType) {
                type.writeSlice(builder, Slices.utf8Slice(JitPageSource.unpack(longs[k])));
            } else {
                type.writeLong(builder, longs[k]);
            }
        }
        return builder.build();
    }

    private static void putSide(Map<String, Object> request, String prefix, Side side, int key, List<JitPredicate> predicates) {
        request.put(prefix + "Table", side.snapshot.metadataLocation());
        request.put(prefix + "Files", side.snapshot.files());
        request.put(prefix + "Rows", side.snapshot.rows());
        request.put(prefix + "Columns", side.columns);
        request.put(prefix + "Key", key);
        int[] bounds = new int[3 * predicates.size()];
        double[] constants = new double[predicates.size()];
        long[] bits = new long[predicates.size()];
        for (int p = 0; p < constants.length; p++) {
            JitPredicate predicate = predicates.get(p);
            bounds[3 * p] = side.index.get(predicate.column());
            bounds[3 * p + 1] = predicate.op();
            bounds[3 * p + 2] = predicate.group();
            constants[p] = predicate.constant();
            bits[p] = predicate.isColumnComparison() ? side.index.get(predicate.other()) : predicate.bits();
        }
        request.put(prefix + "Predicates", bounds);
        request.put(prefix + "Constants", constants);
        request.put(prefix + "Bits", bits);
    }

    private static int[] ints(List<Integer> list) {
        return list.stream().mapToInt(Integer::intValue).toArray();
    }

    @Override
    public SourcePage getNextSourcePage() {
        if (pages == null) {
            try {
                run();
            } catch (RuntimeException e) {
                LOG.warn(e, "The device failed to answer join %s", join);
                throw e;
            }
        }
        if (next >= pages.size()) {
            return null;
        }
        Page page = pages.get(next);
        pages.set(next++, null);
        memory -= page.getRetainedSizeInBytes();
        return SourcePage.create(page);
    }

    @Override
    public long getCompletedBytes() {
        return 0;
    }

    @Override
    public long getReadTimeNanos() {
        return readNanos;
    }

    @Override
    public boolean isFinished() {
        return pages != null && next >= pages.size();
    }

    @Override
    public long getMemoryUsage() {
        return memory;
    }

    @Override
    public void close() {
        pages = List.of();
    }
}
