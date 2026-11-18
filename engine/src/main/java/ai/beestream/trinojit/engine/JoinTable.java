package ai.beestream.trinojit.engine;

import uk.ac.manchester.tornado.api.DataRange;
import uk.ac.manchester.tornado.api.GridScheduler;
import uk.ac.manchester.tornado.api.KernelContext;
import uk.ac.manchester.tornado.api.TaskGraph;
import uk.ac.manchester.tornado.api.TornadoExecutionPlan;
import uk.ac.manchester.tornado.api.TornadoExecutionResult;
import uk.ac.manchester.tornado.api.WorkerGrid1D;
import uk.ac.manchester.tornado.api.enums.DataTransferMode;
import uk.ac.manchester.tornado.api.types.arrays.ByteArray;
import uk.ac.manchester.tornado.api.types.arrays.DoubleArray;
import uk.ac.manchester.tornado.api.types.arrays.IntArray;
import uk.ac.manchester.tornado.api.types.arrays.LongArray;
import uk.ac.manchester.tornado.cudf.Cudf;
import uk.ac.manchester.tornado.cudf.enums.CudfType;

import java.util.ArrayList;
import java.util.List;

/**
 * Two tables' columns, decoded once into device memory, and one plan that inner-joins them on one
 * integer key and computes output columns of each matched pair: the probe table's rows that pass
 * its predicates, each with the build table's row of the same key when that row passes the build's.
 *
 * <p>The build table's keys must be unique ({@link #duplicateKeys}): a probe row matches at most
 * one build row. The load reads both tables and orders the build keys with cuDF; a query reads
 * nothing, filters and probes in one kernel, compacts the matches with cuDF, and copies back only
 * the matched rows of each output (a partial copy per output).
 */
public final class JoinTable implements AutoCloseable {

    /** A join's answer: its rows, per output either doubles or longs (the other null). */
    public record Result(int rows, double[][] doubles, long[][] longs) {}

    public static final int MAX_PREDICATES = 64;
    public static final int MAX_OUTPUTS = 8;
    public static final int MAX_VALUES = 6;
    public static final int MAX_FLAG_BOUNDS = 64;

    /** One table's columns on the device, held as {@link DeviceTable} holds them. */
    private static final class Side {
        final List<String> files;
        final long rows;
        final int cap;
        final IntArray kind;
        final IntArray slot;
        final IntArray ints;
        final LongArray longs;
        final DoubleArray doubles;
        final ByteArray valid;
        final ByteArray lengths;
        final IntArray params = new IntArray(Kernels.P_SIZE);
        final IntArray tooLong;
        final int[] numericFiles;
        final CudfType[] types;
        final int[] stringFiles;
        final int firstString;
        final StringBuilder path = new StringBuilder(1 << 16);
        final long[] rowsHolder = new long[1];

        /** Columns the host gives with each query (a build from another join) rather than read from files. */
        final boolean fromHost;

        Side(List<String> files, long rows, List<DeviceTable.Column> columns) {
            this.fromHost = files == null;
            this.files = files == null ? List.of() : List.copyOf(files);
            this.rows = rows;
            this.cap = (int) ((rows + Kernels.GROUP - 1) / Kernels.GROUP * Kernels.GROUP);
            kind = new IntArray(Math.max(1, columns.size()));
            slot = new IntArray(Math.max(1, columns.size()));
            List<Integer> numeric = new ArrayList<>();
            List<CudfType> typeList = new ArrayList<>();
            List<Integer> strings = new ArrayList<>();
            int nInts = 0;
            int nLongs = 0;
            int nDoubles = 0;
            for (int c = 0; c < columns.size(); c++) {
                DeviceTable.Column column = columns.get(c);
                switch (column.kind()) {
                    case INT -> {
                        kind.set(c, Kernels.INT);
                        slot.set(c, nInts++);
                        numeric.add(column.fileIndex());
                        typeList.add(CudfType.INT32);
                    }
                    case LONG -> {
                        kind.set(c, Kernels.LONG);
                        slot.set(c, nLongs++);
                        numeric.add(column.fileIndex());
                        typeList.add(CudfType.INT64);
                    }
                    case DOUBLE -> {
                        kind.set(c, Kernels.DOUBLE);
                        slot.set(c, nDoubles++);
                        numeric.add(column.fileIndex());
                        typeList.add(CudfType.FLOAT64);
                    }
                    case PACKED_STRING -> {
                        kind.set(c, Kernels.LONG);
                        strings.add(c);
                    }
                }
            }
            firstString = nLongs;
            stringFiles = new int[strings.size()];
            for (int s = 0; s < strings.size(); s++) {
                slot.set(strings.get(s), nLongs + s);
                stringFiles[s] = columns.get(strings.get(s)).fileIndex();
            }
            numericFiles = numeric.stream().mapToInt(Integer::intValue).toArray();
            types = typeList.toArray(new CudfType[0]);
            ints = new IntArray(Math.max(1, nInts * cap));
            longs = new LongArray(Math.max(1, (nLongs + strings.size()) * cap));
            doubles = new DoubleArray(Math.max(1, nDoubles * cap));
            valid = new ByteArray(Math.max(1, (long) (numeric.size() + strings.size()) * cap));
            tooLong = new IntArray(Math.max(1, strings.size()));
            lengths = new ByteArray(Math.max(1, (long) (nLongs + strings.size()) * cap));
            params.set(Kernels.P_ROWS, (int) rows);
            params.set(Kernels.P_CAP, cap);
        }

        void addTasks(TaskGraph graph, String name, KernelContext context, IntArray offsets, ByteArray chars, int charsStride,
                GridScheduler grids) {
            if (fromHost) {
                return;
            }
            if (numericFiles.length > 0) {
                graph.libraryTask(name + "Read", Cudf::readParquetColumns, path, 0, 0, numericFiles, types, rowsHolder, cap, ints, longs, doubles,
                        valid, false);
            }
            for (int s = 0; s < stringFiles.length; s++) {
                graph.libraryTask(name + "Strings" + s, Cudf::readParquetStringColumns, path, new int[] {stringFiles[s]}, rowsHolder, cap, offsets,
                        chars, (long) charsStride, valid, numericFiles.length + s);
                graph.task(name + "Pack" + s, Kernels::packStrings, context, params, offsets, chars, s, firstString + s, longs, tooLong, lengths);
                grids.addWorkerGrid("join." + name + "Pack" + s, grid(cap, Kernels.GROUP));
            }
        }

        void loading(boolean load) {
            params.set(Kernels.P_LOAD, load ? 1 : 0);
            path.setLength(0);
            if (load) {
                path.append(String.join("\n", files));
            }
            rowsHolder[0] = load ? rows : 0;
        }

        boolean fits(int s) {
            return tooLong.get(s) == 0;
        }
    }

    private final Side probe;
    private final Side build;
    private final int outCap;
    private final IntArray jp = new IntArray(JoinKernels.J_SIZE);
    private final int[] sortSize = new int[] {0, 1};
    private final IntArray pPred = new IntArray(3 * MAX_PREDICATES);
    private final DoubleArray pConst = new DoubleArray(MAX_PREDICATES);
    private final LongArray pBits = new LongArray(MAX_PREDICATES);
    private final IntArray bPred = new IntArray(3 * MAX_PREDICATES);
    private final DoubleArray bConst = new DoubleArray(MAX_PREDICATES);
    private final LongArray bBits = new LongArray(MAX_PREDICATES);
    private final IntArray outSpec = new IntArray(3 * MAX_OUTPUTS);
    private final IntArray factorCol = new IntArray(MAX_VALUES * Kernels.FACTORS);
    private final DoubleArray factorA = new DoubleArray(MAX_VALUES * Kernels.FACTORS);
    private final DoubleArray factorB = new DoubleArray(MAX_VALUES * Kernels.FACTORS);
    private final IntArray fPred = new IntArray(3 * MAX_FLAG_BOUNDS);
    private final DoubleArray fConst = new DoubleArray(MAX_FLAG_BOUNDS);
    private final LongArray fBits = new LongArray(MAX_FLAG_BOUNDS);
    private final IntArray count = new IntArray(1);
    private final IntArray dup = new IntArray(1);
    private final DoubleArray outD;
    private final LongArray outL;
    private final TornadoExecutionPlan plan;
    private boolean loaded;
    private boolean duplicate;
    private int buildRows;

    /**
     * @param probeKey the probe's key column, an index into {@code probeColumns}, held as an int or long
     * @param buildKey the build's key column, an index into {@code buildColumns}
     * @param outCap matched rows a query may have
     */
    public JoinTable(List<String> probeFiles, long probeRows, List<DeviceTable.Column> probeColumns, int probeKey, List<String> buildFiles,
            long buildRows, List<DeviceTable.Column> buildColumns, int buildKey, long charsPerString, int outCap) {
        if (probeRows > Integer.MAX_VALUE - Kernels.GROUP || buildRows > Integer.MAX_VALUE - Kernels.GROUP) {
            throw new UnsupportedOperationException("A join side of more than 2^31 rows");
        }
        if (Math.max(1024, charsPerString) > Integer.MAX_VALUE - 8) {
            throw new UnsupportedOperationException("A string column of " + charsPerString + " bytes is beyond the device's 2 GB of string bytes");
        }
        this.probe = new Side(probeFiles, probeRows, probeColumns);
        this.build = new Side(buildFiles, buildRows, buildColumns);
        this.outCap = (int) Math.max(1, Math.min(outCap, probeRows));
        int charsStride = (int) Math.max(1024, charsPerString);
        boolean anyStrings = probe.stringFiles.length + build.stringFiles.length > 0;
        IntArray offsets = new IntArray(anyStrings ? Math.max(probe.cap, build.cap) + 1 : 1);
        ByteArray chars = new ByteArray(anyStrings ? charsStride : 1);
        LongArray bKey = new LongArray(Math.max(1, build.cap));
        IntArray order = new IntArray(Math.max(1, build.cap));
        LongArray sorted = new LongArray(Math.max(1, build.cap));
        ByteArray mask = new ByteArray(Math.max(1, probe.cap));
        IntArray match = new IntArray(Math.max(1, probe.cap));
        IntArray sel = new IntArray(this.outCap);
        outD = new DoubleArray((long) MAX_OUTPUTS * this.outCap);
        outL = new LongArray((long) MAX_OUTPUTS * this.outCap);
        KernelContext context = new KernelContext();
        GridScheduler grids = new GridScheduler();

        jp.set(JoinKernels.J_PROBE_ROWS, (int) probeRows);
        jp.set(JoinKernels.J_PROBE_CAP, probe.cap);
        jp.set(JoinKernels.J_BUILD_ROWS, (int) buildRows);
        jp.set(JoinKernels.J_BUILD_CAP, build.cap);
        jp.set(JoinKernels.J_PROBE_KEY, probeKey);
        jp.set(JoinKernels.J_BUILD_KEY, buildKey);
        jp.set(JoinKernels.J_OUT_CAP, this.outCap);
        jp.set(JoinKernels.J_PROBE_COLUMNS, probeColumns.size());
        jp.set(JoinKernels.J_BUILD_EACH, build.fromHost ? 1 : 0);
        this.buildRows = (int) buildRows;

        TaskGraph graph = new TaskGraph("join")
                .transferToDevice(DataTransferMode.EVERY_EXECUTION, jp, probe.params, build.params, pPred, pConst, pBits, bPred, bConst, bBits,
                        outSpec, factorCol, factorA, factorB, fPred, fConst, fBits, dup);
        if (build.fromHost) {
            graph.transferToDevice(DataTransferMode.EVERY_EXECUTION, build.ints, build.longs, build.doubles);
        }
        graph
                .transferToDevice(DataTransferMode.FIRST_EXECUTION, probe.lengths, build.lengths, probe.kind, probe.slot, probe.ints, probe.longs, probe.doubles, probe.valid,
                        probe.tooLong, build.kind, build.slot, build.valid, build.tooLong, offsets, chars,
                        bKey, order, sorted, mask, match, sel, count, outD, outL);
        if (!build.fromHost) {
            graph.transferToDevice(DataTransferMode.FIRST_EXECUTION, build.ints, build.longs, build.doubles);
        }
        probe.addTasks(graph, "probe", context, offsets, chars, charsStride, grids);
        build.addTasks(graph, "build", context, offsets, chars, charsStride, grids);
        graph.task("keys", JoinKernels::buildKeys, context, jp, build.kind, build.slot, build.ints, build.longs, bKey)
                .libraryTask("sort", Cudf::sortedOrderLongs, sortSize, bKey, build.cap, order)
                .task("gather", JoinKernels::gatherKeys, context, jp, bKey, order, sorted, dup)
                .task("probe", kernel("probe"), context, jp, probe.kind, probe.slot, probe.ints, probe.longs, probe.doubles, pPred, pConst, pBits,
                        build.kind, build.slot, build.ints, build.longs, build.doubles, bPred, bConst, bBits, sorted, order, mask, match,
                        probe.lengths, build.lengths)
                .libraryTask("select", Cudf::selectedIndices, (int) probeRows, this.outCap, mask, sel, count)
                .task("emit", kernel("emit"), context, jp, probe.kind, probe.slot, probe.ints, probe.longs, probe.doubles, build.kind, build.slot,
                        build.ints, build.longs, build.doubles, sel, match, count, outSpec, factorCol, factorA, factorB, fPred, fConst, fBits, outD,
                        outL, probe.lengths, build.lengths)
                .transferToHost(DataTransferMode.EVERY_EXECUTION, count, dup, probe.tooLong, build.tooLong)
                .transferToHost(DataTransferMode.UNDER_DEMAND, outD, outL);
        grids.addWorkerGrid("join.keys", grid(build.cap, Kernels.GROUP));
        grids.addWorkerGrid("join.gather", grid(build.cap, Kernels.GROUP));
        grids.addWorkerGrid("join.probe", grid(probe.cap, Kernels.GROUP));
        grids.addWorkerGrid("join.emit", grid((this.outCap + Kernels.GROUP - 1) / Kernels.GROUP * Kernels.GROUP, Kernels.GROUP));
        this.plan = new TornadoExecutionPlan(graph.snapshot()).withGridScheduler(grids);
    }

    /** A kernel of more parameters than the typed task overloads take. */
    private static java.lang.reflect.Method kernel(String name) {
        for (java.lang.reflect.Method m : JoinKernels.class.getDeclaredMethods()) {
            if (m.getName().equals(name)) {
                return m;
            }
        }
        throw new IllegalStateException("No kernel " + name);
    }

    private static WorkerGrid1D grid(int global, int local) {
        WorkerGrid1D grid = new WorkerGrid1D(Math.max(local, global));
        grid.setLocalWork(local, 1, 1);
        return grid;
    }

    /** Reads both tables, packs their strings, and orders the build keys. */
    private void load() {
        probe.loading(true);
        build.loading(true);
        jp.set(JoinKernels.J_MODE, JoinKernels.LOAD);
        jp.set(JoinKernels.J_PROBE_PREDS, 0);
        jp.set(JoinKernels.J_BUILD_PREDS, 0);
        jp.set(JoinKernels.J_OUTPUTS, 0);
        sortSize[0] = build.fromHost ? 0 : (int) build.rows;
        jp.set(JoinKernels.J_BUILD_ROWS, build.fromHost ? 0 : (int) build.rows);
        dup.set(0, 0);
        try {
            plan.execute();
        } finally {
            probe.loading(false);
            build.loading(false);
            sortSize[0] = 0;
        }
        duplicate = dup.get(0) != 0;
        loaded = true;
    }

    /** Whether two build rows share a key, which this join cannot answer; loads the tables first. */
    public synchronized boolean duplicateKeys() {
        if (!loaded) {
            load();
        }
        return duplicate;
    }

    /**
     * The build's rows for the next query, from the host: per column, a long[] (ints, longs and
     * packed strings) or a double[], at most the capacity the table was made with.
     */
    public synchronized void setBuild(List<Object> columns, int rows) {
        if (!build.fromHost || rows > build.cap) {
            throw new IllegalArgumentException("A build from the host of " + rows + " rows, beyond " + build.cap);
        }
        for (int c = 0; c < columns.size(); c++) {
            int kind = build.kind.get(c);
            int base = build.slot.get(c) * build.cap;
            if (kind == Kernels.DOUBLE) {
                double[] values = (double[]) columns.get(c);
                for (int i = 0; i < rows; i++) {
                    build.doubles.set(base + i, values[i]);
                }
            } else if (kind == Kernels.INT) {
                long[] values = (long[]) columns.get(c);
                for (int i = 0; i < rows; i++) {
                    build.ints.set(base + i, (int) values[i]);
                }
            } else {
                long[] values = (long[]) columns.get(c);
                for (int i = 0; i < rows; i++) {
                    build.longs.set(base + i, values[i]);
                }
            }
        }
        buildRows = rows;
    }

    public synchronized int buildCapacity() {
        return build.cap;
    }

    /** Whether a packed-string column of a side has every value in 8 bytes with no zero byte. */
    public synchronized boolean fits(boolean probeSide, int column) {
        if (!loaded) {
            load();
        }
        Side side = probeSide ? probe : build;
        return side.fits(side.slot.get(column) - side.firstString);
    }

    /**
     * Joins and computes the outputs of each matched pair.
     *
     * @param probePredicates bounds over the probe's columns, as {@link DeviceTable#aggregate} takes them
     * @param buildPredicates bounds over the build's columns
     * @param outputs (kind, a, b) per output, kinds in {@link JoinKernels}; columns probe first, then build
     * @param factorColumns {@link Kernels#FACTORS} per value expression, over the pair's columns
     * @param flagBounds (column, operator, group) per bound of the flag outputs, over the pair's columns
     */
    public synchronized Result join(int[] probePredicates, double[] probeConstants, long[] probeBits, int[] buildPredicates,
            double[] buildConstants, long[] buildBits, int[] outputs, int[] factorColumns, double[] a, double[] b, int[] flagBounds,
            double[] flagConstants, long[] flagBits) {
        int nOut = outputs.length / 3;
        if (probeConstants.length > MAX_PREDICATES || buildConstants.length > MAX_PREDICATES || nOut > MAX_OUTPUTS
                || factorColumns.length > MAX_VALUES * Kernels.FACTORS || flagConstants.length > MAX_FLAG_BOUNDS) {
            throw new IllegalArgumentException("Join beyond the plan's limits");
        }
        if (!loaded) {
            load();
        }
        if (duplicate) {
            throw new UnsupportedOperationException("The build table has duplicate keys");
        }
        if (build.fromHost) {
            jp.set(JoinKernels.J_BUILD_ROWS, buildRows);
            sortSize[0] = buildRows;
        }
        dup.set(0, 0);
        set(pPred, pConst, pBits, probePredicates, probeConstants, probeBits);
        set(bPred, bConst, bBits, buildPredicates, buildConstants, buildBits);
        set(fPred, fConst, fBits, flagBounds, flagConstants, flagBits);
        for (int i = 0; i < outputs.length; i++) {
            outSpec.set(i, outputs[i]);
        }
        for (int i = 0; i < factorColumns.length; i++) {
            factorCol.set(i, factorColumns[i]);
            factorA.set(i, a[i]);
            factorB.set(i, b[i]);
        }
        jp.set(JoinKernels.J_MODE, JoinKernels.QUERY);
        jp.set(JoinKernels.J_PROBE_PREDS, probeConstants.length);
        jp.set(JoinKernels.J_BUILD_PREDS, buildConstants.length);
        jp.set(JoinKernels.J_OUTPUTS, nOut);
        TornadoExecutionResult result;
        try {
            result = plan.execute();
        } finally {
            sortSize[0] = 0;
        }
        if (build.fromHost && dup.get(0) != 0) {
            throw new UnsupportedOperationException("The build from the host has duplicate keys");
        }
        int n = count.get(0);
        double[][] doubles = new double[nOut][];
        long[][] longs = new long[nOut][];
        for (int o = 0; o < nOut; o++) {
            boolean isDouble = outputs[3 * o] == JoinKernels.OUT_VALUE || outputs[3 * o] == JoinKernels.OUT_DOUBLE;
            long base = (long) o * outCap;
            // A partial copy of size 0 copies the whole array: none at all when nothing matched.
            if (isDouble) {
                if (n > 0) {
                    result.transferToHost(new DataRange(outD).withOffset(base).withSize(n));
                }
                double[] column = new double[n];
                for (int k = 0; k < n; k++) {
                    column[k] = outD.get((int) base + k);
                }
                doubles[o] = column;
            } else {
                if (n > 0) {
                    result.transferToHost(new DataRange(outL).withOffset(base).withSize(n));
                }
                long[] column = new long[n];
                for (int k = 0; k < n; k++) {
                    column[k] = outL.get((int) base + k);
                }
                longs[o] = column;
            }
        }
        return new Result(n, doubles, longs);
    }

    private static void set(IntArray pred, DoubleArray constants, LongArray bits, int[] predicates, double[] c, long[] b) {
        for (int i = 0; i < predicates.length; i++) {
            pred.set(i, predicates[i]);
        }
        for (int i = 0; i < c.length; i++) {
            constants.set(i, c[i]);
            bits.set(i, b[i]);
        }
    }

    public int outCap() {
        return outCap;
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
