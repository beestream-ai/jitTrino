package ai.beestream.trinojit.engine;

import uk.ac.manchester.tornado.api.GridScheduler;
import uk.ac.manchester.tornado.api.KernelContext;
import uk.ac.manchester.tornado.api.TaskGraph;
import uk.ac.manchester.tornado.api.TornadoExecutionPlan;
import uk.ac.manchester.tornado.api.WorkerGrid1D;
import uk.ac.manchester.tornado.api.enums.DataTransferMode;
import uk.ac.manchester.tornado.api.types.arrays.ByteArray;
import uk.ac.manchester.tornado.api.types.arrays.DoubleArray;
import uk.ac.manchester.tornado.api.types.arrays.IntArray;
import uk.ac.manchester.tornado.api.types.arrays.LongArray;
import uk.ac.manchester.tornado.cudf.Cudf;
import uk.ac.manchester.tornado.cudf.enums.CudfAggregation;
import uk.ac.manchester.tornado.cudf.enums.CudfType;

import java.util.ArrayList;
import java.util.List;

/**
 * Columns of a set of Parquet files, decoded once into device memory, and one plan that filters,
 * projects and aggregates them by group for any query of that shape.
 *
 * <p>The first {@link #aggregate} reads the files; later ones read nothing and run over the
 * resident columns. A query is data: predicates, group keys and value expressions travel in small
 * arrays, so every query over the table reuses the one compiled plan.
 */
public final class DeviceTable implements AutoCloseable {

    /** A column of the table: its index in the files and how it is held. */
    public enum Kind {
        /** INT32 or DATE. */
        INT,
        /** INT64. */
        LONG,
        /** DOUBLE. */
        DOUBLE,
        /** A string of up to 8 bytes, packed into an INT64 that orders as the string does. */
        PACKED_STRING
    }

    /** A column to hold: the file's column index and its kind. */
    public record Column(int fileIndex, Kind kind) {}

    public static final int MAX_PREDICATES = 16;
    public static final int MAX_KEYS = 4;
    public static final int MAX_VALUES = 8;
    public static final int MAX_GROUPS = 1 << 16;

    private final List<String> files;
    private final long rows;
    private final int cap;
    private final StringBuilder path = new StringBuilder(1 << 16);
    private final long[] rowsHolder = new long[1];
    private final int[] groupSize = new int[3];
    private final IntArray params = new IntArray(Kernels.P_SIZE);
    private final IntArray pred = new IntArray(2 * MAX_PREDICATES);
    private final DoubleArray predConst = new DoubleArray(MAX_PREDICATES);
    private final IntArray keyCol = new IntArray(MAX_KEYS);
    private final IntArray factorCol = new IntArray(MAX_VALUES * Kernels.FACTORS);
    private final DoubleArray factorA = new DoubleArray(MAX_VALUES * Kernels.FACTORS);
    private final DoubleArray factorB = new DoubleArray(MAX_VALUES * Kernels.FACTORS);
    private final IntArray groups = new IntArray(1);
    private final IntArray tooLong = new IntArray(1);
    private final LongArray groupKeys = new LongArray(MAX_KEYS * MAX_GROUPS);
    private final DoubleArray groupResults = new DoubleArray(MAX_VALUES * MAX_GROUPS);
    private final TornadoExecutionPlan plan;
    private boolean loaded;

    public DeviceTable(List<String> files, long rows, List<Column> columns, long charsPerString) {
        this.files = List.copyOf(files);
        this.rows = rows;
        this.cap = (int) ((rows + Kernels.GROUP - 1) / Kernels.GROUP * Kernels.GROUP);

        List<Integer> numeric = new ArrayList<>();
        List<CudfType> types = new ArrayList<>();
        List<Integer> strings = new ArrayList<>();
        IntArray colKind = new IntArray(columns.size());
        IntArray colSlot = new IntArray(columns.size());
        int ints = 0;
        int longs = 0;
        int doubles = 0;
        for (int c = 0; c < columns.size(); c++) {
            Column column = columns.get(c);
            switch (column.kind()) {
                case INT -> {
                    colKind.set(c, Kernels.INT);
                    colSlot.set(c, ints++);
                    numeric.add(column.fileIndex());
                    types.add(CudfType.INT32);
                }
                case LONG -> {
                    colKind.set(c, Kernels.LONG);
                    colSlot.set(c, longs++);
                    numeric.add(column.fileIndex());
                    types.add(CudfType.INT64);
                }
                case DOUBLE -> {
                    colKind.set(c, Kernels.DOUBLE);
                    colSlot.set(c, doubles++);
                    numeric.add(column.fileIndex());
                    types.add(CudfType.FLOAT64);
                }
                case PACKED_STRING -> {
                    colKind.set(c, Kernels.LONG);
                    strings.add(c);
                }
            }
        }
        // Packed strings take the long slots after the INT64 columns'.
        int[] stringColumns = new int[strings.size()];
        for (int s = 0; s < strings.size(); s++) {
            colSlot.set(strings.get(s), longs + s);
            stringColumns[s] = columns.get(strings.get(s)).fileIndex();
        }
        int longSlots = longs + strings.size();
        int charsStride = (int) Math.max(1024, charsPerString);

        IntArray intData = new IntArray(Math.max(1, ints * cap));
        LongArray longData = new LongArray(Math.max(1, longSlots * cap));
        DoubleArray doubleData = new DoubleArray(Math.max(1, doubles * cap));
        IntArray offsets = new IntArray(Math.max(1, strings.size() * (cap + 1)));
        ByteArray chars = new ByteArray(Math.max(1, (long) strings.size() * charsStride));
        ByteArray valid = new ByteArray(Math.max(1, (long) (numeric.size() + strings.size()) * cap));
        LongArray keys = new LongArray(MAX_KEYS * cap);
        DoubleArray values = new DoubleArray(MAX_VALUES * cap);
        LongArray outKeys = new LongArray(MAX_KEYS * cap);
        DoubleArray outResults = new DoubleArray(MAX_VALUES * cap);
        KernelContext context = new KernelContext();

        TaskGraph graph =
                new TaskGraph("table")
                        .transferToDevice(
                                DataTransferMode.EVERY_EXECUTION,
                                params, pred, predConst, keyCol, factorCol, factorA, factorB)
                        .transferToDevice(
                                DataTransferMode.FIRST_EXECUTION,
                                colKind, colSlot, intData, longData, doubleData, offsets, chars, valid,
                                keys, values, outKeys, outResults, groups, groupKeys, groupResults, tooLong)
                        .libraryTask(
                                "read", Cudf::readParquetColumns, path, 0, 0,
                                numeric.stream().mapToInt(Integer::intValue).toArray(),
                                types.toArray(new CudfType[0]),
                                rowsHolder, cap, intData, longData, doubleData, valid, false);
        if (!strings.isEmpty()) {
            graph.libraryTask(
                    "readStrings", Cudf::readParquetStringColumns, path, stringColumns, rowsHolder, cap,
                    offsets, chars, (long) charsStride, valid, numeric.size());
            for (int s = 0; s < strings.size(); s++) {
                graph.task(
                        "pack" + s, Kernels::packStrings, context, params, offsets, chars, s, charsStride,
                        longs + s, longData, tooLong);
            }
        }
        graph.task(
                        "evaluate", Kernels::evaluate, context, params, colKind, colSlot, pred, predConst,
                        keyCol, factorCol, factorA, factorB, intData, longData, doubleData, keys, values)
                .libraryTask(
                        "aggregate", Cudf::groupAggregateLongs, groupSize, CudfAggregation.SUM.code(),
                        keys, values, cap, outKeys, outResults, groups)
                .task(
                        "collect", Kernels::collectGroups, context, params, groups, outKeys, outResults,
                        MAX_GROUPS, groupKeys, groupResults)
                .transferToHost(DataTransferMode.EVERY_EXECUTION, groups, groupKeys, groupResults, tooLong);

        GridScheduler grids = new GridScheduler();
        List<String> rowTasks = new ArrayList<>(List.of("evaluate"));
        for (int s = 0; s < strings.size(); s++) {
            rowTasks.add("pack" + s);
        }
        for (String task : rowTasks) {
            WorkerGrid1D grid = new WorkerGrid1D(cap);
            grid.setLocalWork(Kernels.GROUP, 1, 1);
            grids.addWorkerGrid("table." + task, grid);
        }
        WorkerGrid1D collect = new WorkerGrid1D(MAX_GROUPS);
        collect.setLocalWork(Kernels.GROUP, 1, 1);
        grids.addWorkerGrid("table.collect", collect);
        this.plan = new TornadoExecutionPlan(graph.snapshot()).withGridScheduler(grids);
    }

    /** A grouped aggregation's answer: per group, its keys and the sum of each value. */
    public record Result(int groups, long[][] keys, double[][] sums) {}

    /**
     * Sums each value expression per group of the rows that pass every predicate.
     *
     * @param predicates (column, operator) pairs, operators as in {@link Kernels}
     * @param constants one per predicate
     * @param keyColumns the group-key columns, or {@code {-1}} for one group
     * @param factorColumns {@link Kernels#FACTORS} per value: a column, -1 for 1, -2 for none
     */
    public synchronized Result aggregate(
            int[] predicates, double[] constants, int[] keyColumns, int[] factorColumns,
            double[] a, double[] b) {
        int nPred = constants.length;
        int nKeys = keyColumns.length;
        int nValues = factorColumns.length / Kernels.FACTORS;
        if (nPred > MAX_PREDICATES || nKeys > MAX_KEYS || nValues > MAX_VALUES || nKeys == 0) {
            throw new IllegalArgumentException("Query beyond the plan's limits");
        }
        params.set(Kernels.P_ROWS, (int) rows);
        params.set(Kernels.P_CAP, cap);
        params.set(Kernels.P_PREDS, nPred);
        params.set(Kernels.P_KEYS, nKeys);
        params.set(Kernels.P_VALUES, nValues);
        for (int i = 0; i < 2 * nPred; i++) {
            pred.set(i, predicates[i]);
        }
        for (int i = 0; i < nPred; i++) {
            predConst.set(i, constants[i]);
        }
        for (int i = 0; i < nKeys; i++) {
            keyCol.set(i, keyColumns[i]);
        }
        for (int i = 0; i < factorColumns.length; i++) {
            factorCol.set(i, factorColumns[i]);
            factorA.set(i, a[i]);
            factorB.set(i, b[i]);
        }
        groupSize[0] = cap;
        groupSize[1] = nKeys;
        groupSize[2] = nValues;
        path.setLength(0);
        if (!loaded) {
            path.append(String.join("\n", files));
            rowsHolder[0] = rows;
        } else {
            rowsHolder[0] = 0;
        }
        plan.execute();
        loaded = true;

        if (tooLong.get(0) != 0) {
            throw new UnsupportedOperationException("A grouped string column has values longer than 8 bytes");
        }
        int n = groups.get(0);
        if (n > MAX_GROUPS) {
            throw new IllegalStateException(n + " groups, beyond " + MAX_GROUPS);
        }
        List<Integer> live = new ArrayList<>();
        for (int g = 0; g < n; g++) {
            if (groupKeys.get(g) != Kernels.SENTINEL) {
                live.add(g);
            }
        }
        long[][] keys = new long[nKeys][live.size()];
        double[][] sums = new double[nValues][live.size()];
        for (int j = 0; j < live.size(); j++) {
            int g = live.get(j);
            for (int k = 0; k < nKeys; k++) {
                keys[k][j] = groupKeys.get(k * MAX_GROUPS + g);
            }
            for (int v = 0; v < nValues; v++) {
                sums[v][j] = groupResults.get(v * MAX_GROUPS + g);
            }
        }
        return new Result(live.size(), keys, sums);
    }

    public long rows() {
        return rows;
    }

    @Override
    public void close() {
        try {
            plan.freeDeviceMemory();
            plan.close();
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }
}
