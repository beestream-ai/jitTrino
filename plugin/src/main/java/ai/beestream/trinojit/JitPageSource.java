package ai.beestream.trinojit;

import io.airlift.slice.Slices;
import io.trino.spi.Page;
import io.trino.spi.TrinoException;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.connector.ConnectorPageSource;
import io.trino.spi.connector.SourcePage;
import io.trino.spi.type.Type;
import io.trino.spi.type.VarcharType;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static io.trino.spi.StandardErrorCode.NOT_SUPPORTED;

/** The aggregated rows of a table whose filter, projections and aggregation run on the device. */
final class JitPageSource implements ConnectorPageSource {

    private static final int ONE = -1;
    private static final int NONE = -2;

    // a value's aggregation, as the engine's Kernels numbers them
    private static final int OP_SUM = 0;
    private static final int OP_MIN = 1;
    private static final int OP_MAX = 2;

    private final Page page;
    private final long readNanos;
    private boolean finished;

    JitPageSource(JitTableHandle table, IcebergTables.Snapshot snapshot, List<ColumnHandle> requested) {
        JitAggregation aggregation = table.aggregation().orElseThrow(() -> new TrinoException(NOT_SUPPORTED,
                "The jit catalog answers aggregations it can run on the device; use the iceberg catalog for this query"));
        long t0 = System.nanoTime();

        // The base columns the device needs, in first-use order.
        Map<String, Integer> index = new LinkedHashMap<>();
        Map<String, JitColumnHandle> byName = new HashMap<>();
        for (JitColumnHandle c : snapshot.columns()) {
            byName.put(c.name(), c);
        }
        List<int[]> columns = new ArrayList<>();
        java.util.function.ToIntFunction<String> use = name -> index.computeIfAbsent(name, n -> {
            JitColumnHandle c = byName.get(n);
            columns.add(new int[] {c.fileIndex(), c.kind()});
            return columns.size() - 1;
        });

        int[] predicates = new int[3 * table.predicates().size()];
        double[] constants = new double[table.predicates().size()];
        long[] bits = new long[table.predicates().size()];
        for (int p = 0; p < constants.length; p++) {
            JitPredicate predicate = table.predicates().get(p);
            predicates[3 * p] = use.applyAsInt(predicate.column());
            predicates[3 * p + 1] = predicate.op();
            predicates[3 * p + 2] = predicate.group();
            constants[p] = predicate.constant();
            bits[p] = predicate.isColumnComparison() ? use.applyAsInt(predicate.other()) : predicate.bits();
        }
        int[] keys = new int[Math.max(1, aggregation.groupBy().size())];
        keys[0] = ONE;
        for (int k = 0; k < aggregation.groupBy().size(); k++) {
            keys[k] = use.applyAsInt(aggregation.groupBy().get(k).name());
        }

        // Value expressions: one per distinct argument, and a count.
        List<Integer> factorCols = new ArrayList<>();
        List<Double> a = new ArrayList<>();
        List<Double> b = new ArrayList<>();
        Map<String, Integer> valueOf = new LinkedHashMap<>();
        List<Integer> ops = new ArrayList<>();
        java.util.function.BiFunction<JitColumnHandle, Integer, Integer> value = (arg, op) -> valueOf.computeIfAbsent(
                (arg == null ? "*" : arg.name()) + "#" + op, n -> {
            ops.add(op);
            int slots = 0;
            if (arg == null) {
                factorCols.add(ONE);
                a.add(0.0);
                b.add(1.0);
                slots = 1;
            } else if (arg.fromTable()) {
                factorCols.add(use.applyAsInt(arg.name()));
                a.add(1.0);
                b.add(0.0);
                slots = 1;
            } else {
                for (int f = 0; f < arg.factorColumns().size(); f++) {
                    String col = arg.factorColumns().get(f);
                    factorCols.add(col == null ? ONE : use.applyAsInt(col));
                    a.add(arg.factorA().get(f));
                    b.add(arg.factorB().get(f));
                    slots++;
                }
            }
            for (; slots < JitMetadata.FACTORS; slots++) {
                factorCols.add(NONE);
                a.add(0.0);
                b.add(0.0);
            }
            return valueOf.size();
        });
        int count = value.apply(null, OP_SUM);
        int[] sumOf = new int[aggregation.aggregates().size()];
        for (int i = 0; i < sumOf.length; i++) {
            JitColumnHandle agg = aggregation.aggregates().get(i);
            int op = switch (agg.function()) {
                case "min" -> OP_MIN;
                case "max" -> OP_MAX;
                default -> OP_SUM;
            };
            sumOf[i] = agg.function().equals("count") ? count : value.apply(agg.argument().orElseThrow(), op);
        }

        Map<String, Object> request = new HashMap<>();
        request.put("op", "aggregate");
        request.put("table", snapshot.metadataLocation());
        request.put("files", snapshot.files());
        request.put("rows", snapshot.rows());
        request.put("columns", columns);
        request.put("chars", snapshot.rows() * 2 + (1 << 20));
        request.put("predicates", predicates);
        request.put("constants", constants);
        request.put("bits", bits);
        request.put("keys", keys);
        request.put("factors", factorCols.stream().mapToInt(Integer::intValue).toArray());
        request.put("a", a.stream().mapToDouble(Double::doubleValue).toArray());
        request.put("b", b.stream().mapToDouble(Double::doubleValue).toArray());
        request.put("ops", ops.stream().mapToInt(Integer::intValue).toArray());
        long[] keyLow = new long[keys.length];
        long[] keyHigh = new long[keys.length];
        java.util.Arrays.fill(keyLow, Long.MIN_VALUE);
        for (int k = 0; k < aggregation.groupBy().size(); k++) {
            long[] range = keyRange(aggregation.groupBy().get(k), table, snapshot);
            if (range != null) {
                keyLow[k] = range[0];
                keyHigh[k] = range[1];
            }
        }
        request.put("keyLow", keyLow);
        request.put("keyHigh", keyHigh);
        Map<String, Object> reply = EngineBridge.engine().apply(request);
        int groups = (Integer) reply.get("groups");
        long[][] groupKeys = (long[][]) reply.get("keys");
        double[][] sums = (double[][]) reply.get("sums");

        boolean global = aggregation.groupBy().isEmpty();
        int positions = global ? 1 : groups;
        List<Block> blocks = new ArrayList<>();
        List<String> groupNames = aggregation.groupBy().stream().map(JitColumnHandle::name).toList();
        for (ColumnHandle handle : requested) {
            // A group key is the scan's Iceberg column; an aggregate is this connector's column.
            JitColumnHandle column = handle instanceof JitColumnHandle own ? own : null;
            Type type;
            int k;
            if (column == null) {
                io.trino.plugin.iceberg.IcebergColumnHandle iceberg = (io.trino.plugin.iceberg.IcebergColumnHandle) handle;
                type = iceberg.getType();
                k = groupNames.indexOf(iceberg.getName());
            } else {
                type = column.type();
                k = aggregation.groupBy().indexOf(column);
            }
            BlockBuilder builder = type.createBlockBuilder(null, positions);
            int agg = column == null ? -1 : aggregation.aggregates().indexOf(column);
            for (int g = 0; g < positions; g++) {
                if (k >= 0) {
                    long key = groupKeys[k][g];
                    if (type instanceof VarcharType) {
                        type.writeSlice(builder, Slices.utf8Slice(unpack(key)));
                    } else {
                        type.writeLong(builder, key);
                    }
                    continue;
                }
                double n = groups == 0 ? 0 : sums[count][g];
                switch (column.function()) {
                    case "count" -> type.writeLong(builder, (long) n);
                    case "sum" -> {
                        if (n == 0) {
                            builder.appendNull();
                        } else {
                            type.writeDouble(builder, sums[sumOf[agg]][g]);
                        }
                    }
                    case "avg" -> {
                        if (n == 0) {
                            builder.appendNull();
                        } else {
                            type.writeDouble(builder, sums[sumOf[agg]][g] / n);
                        }
                    }
                    case "min", "max" -> {
                        if (n == 0) {
                            builder.appendNull();
                        } else if (type instanceof io.trino.spi.type.DoubleType) {
                            type.writeDouble(builder, sums[sumOf[agg]][g]);
                        } else {
                            type.writeLong(builder, (long) sums[sumOf[agg]][g]);
                        }
                    }
                    default -> throw new IllegalStateException(column.function());
                }
            }
            blocks.add(builder.build());
        }
        this.page = new Page(positions, blocks.toArray(new Block[0]));
        this.readNanos = System.nanoTime() - t0;
    }

    /**
     * The values a numeric group key can take among the rows that pass: its range in the manifests,
     * narrowed by each clause of the table's predicates on the key alone; null when unknown.
     */
    private static long[] keyRange(JitColumnHandle key, JitTableHandle table, IcebergTables.Snapshot snapshot) {
        if (key.kind() != Handles.INT && key.kind() != Handles.LONG) {
            return null;
        }
        double[] manifest = snapshot.range(key.name());
        if (manifest == null) {
            return null;
        }
        double low = manifest[0];
        double high = manifest[1];
        List<JitPredicate> predicates = table.predicates();
        for (int p = 0; p < predicates.size(); ) {
            int clause = predicates.get(p).clause();
            boolean onKey = true;
            double clauseLow = Double.POSITIVE_INFINITY;
            double clauseHigh = Double.NEGATIVE_INFINITY;
            int q = p;
            while (q < predicates.size() && predicates.get(q).clause() == clause) {
                int group = predicates.get(q).group();
                double rangeLow = Double.NEGATIVE_INFINITY;
                double rangeHigh = Double.POSITIVE_INFINITY;
                for (; q < predicates.size() && predicates.get(q).group() == group; q++) {
                    JitPredicate bound = predicates.get(q);
                    if (!bound.column().equals(key.name()) || bound.isColumnComparison()) {
                        onKey = false;
                    }
                    double k = bound.constant();
                    switch (bound.op()) {
                        case JitMetadata.EQ -> {
                            rangeLow = Math.max(rangeLow, k);
                            rangeHigh = Math.min(rangeHigh, k);
                        }
                        case JitMetadata.GT -> rangeLow = Math.max(rangeLow, Math.floor(k) + 1);
                        case JitMetadata.GE -> rangeLow = Math.max(rangeLow, Math.ceil(k));
                        case JitMetadata.LT -> rangeHigh = Math.min(rangeHigh, Math.ceil(k) - 1);
                        case JitMetadata.LE -> rangeHigh = Math.min(rangeHigh, Math.floor(k));
                        default -> onKey = false;
                    }
                }
                clauseLow = Math.min(clauseLow, rangeLow);
                clauseHigh = Math.max(clauseHigh, rangeHigh);
            }
            if (onKey) {
                low = Math.max(low, clauseLow);
                high = Math.min(high, clauseHigh);
            }
            p = q;
        }
        if (Double.isInfinite(low) || Double.isInfinite(high) || Math.abs(low) > (1L << 53) || Math.abs(high) > (1L << 53)) {
            return null;
        }
        return new long[] {(long) low, (long) high};
    }

    static String unpack(long packed) {
        byte[] bytes = new byte[8];
        int n = 0;
        for (int i = 7; i >= 0; i--) {
            byte b = (byte) (packed >>> (8 * i));
            if (b == 0) {
                break;
            }
            bytes[n++] = b;
        }
        return new String(bytes, 0, n, StandardCharsets.UTF_8);
    }

    @Override
    public SourcePage getNextSourcePage() {
        if (finished) {
            return null;
        }
        finished = true;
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
        return finished;
    }

    @Override
    public long getMemoryUsage() {
        return page.getRetainedSizeInBytes();
    }

    @Override
    public void close() {}
}
