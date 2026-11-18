package ai.beestream.trinojit.engine;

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
import uk.ac.manchester.tornado.cudf.enums.CudfAggregation;
import uk.ac.manchester.tornado.cudf.enums.CudfType;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Columns of a set of Parquet files, decoded once into device memory, and one plan that filters,
 * projects and aggregates them by group for any query of that shape.
 *
 * <p>The first {@link #aggregate} reads the files, packs string columns into longs and gives each
 * a dictionary when it has few distinct values. Later queries read nothing. A query whose group
 * keys all have dictionaries runs on the dense path, one kernel and no intermediate columns; any
 * other runs on the hashed path, cuDF grouping chunks of rows.
 */
public final class DeviceTable implements AutoCloseable {

    /** A column of the table: how it is held. */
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

    /** A grouped aggregation's answer: per group, its keys and the sum of each value. */
    public record Result(int groups, long[][] keys, double[][] sums) {}

    public static final int MAX_PREDICATES = 64;
    public static final int MAX_KEYS = 4;
    /** Value expressions a query may have; one more is kept for the rows a group counts. */
    public static final int MAX_VALUES = 7;
    public static final int MAX_GROUPS = 1 << 16;
    private static final int CHUNK = 1 << 22;

    private final List<String> files;
    private final List<Column> columns;
    private final long rows;
    private final int cap;
    private final int chunk;
    private final int strings;
    private final int firstString;
    private final int[] stringOf;
    private final StringBuilder path = new StringBuilder(1 << 16);
    private final long[] rowsHolder = new long[1];
    private final int[] groupSize = new int[3];
    private final IntArray params = new IntArray(Kernels.P_SIZE);
    private final IntArray pred = new IntArray(3 * MAX_PREDICATES);
    private final DoubleArray predConst = new DoubleArray(MAX_PREDICATES);
    private final LongArray predBits = new LongArray(MAX_PREDICATES);
    private final IntArray keyCol = new IntArray(MAX_KEYS);
    private final IntArray keyString = new IntArray(MAX_KEYS);
    // Per dense key: its multiplier, its range's low and its size (a numeric key's span).
    private final LongArray keyInfo = new LongArray(3 * MAX_KEYS);
    private final IntArray factorCol = new IntArray((MAX_VALUES + 1) * Kernels.FACTORS);
    private final DoubleArray factorA = new DoubleArray((MAX_VALUES + 1) * Kernels.FACTORS);
    private final DoubleArray factorB = new DoubleArray((MAX_VALUES + 1) * Kernels.FACTORS);
    private final LongArray dict;
    private final IntArray dictSize;
    private final LongArray longData;
    // The dense path's slots, then a flag: a row's numeric key fell outside its range.
    private final DoubleArray slots = new DoubleArray(Kernels.SLOTS + 1);
    private final IntArray groups = new IntArray(1);
    // Per value: its aggregation, Kernels.OP_*; and the hashed path's min and max group-bys.
    private final IntArray valueOp = new IntArray(MAX_VALUES + 1);
    private final int[] groupSizeMin = new int[3];
    private final int[] groupSizeMax = new int[3];
    private final IntArray groupsMin = new IntArray(1);
    private final IntArray groupsMax = new IntArray(1);
    private final LongArray groupKeysMin = new LongArray(MAX_KEYS * MAX_GROUPS);
    private final DoubleArray groupResultsMin = new DoubleArray((MAX_VALUES + 1) * MAX_GROUPS);
    private final LongArray groupKeysMax = new LongArray(MAX_KEYS * MAX_GROUPS);
    private final DoubleArray groupResultsMax = new DoubleArray((MAX_VALUES + 1) * MAX_GROUPS);
    private int[] ops = new int[0];
    // Per string column: 1 once the load finds a value longer than 8 bytes, which cannot be a key.
    private final IntArray tooLong;
    private boolean[] fits = new boolean[0];
    private final LongArray groupKeys = new LongArray(MAX_KEYS * MAX_GROUPS);
    private final DoubleArray groupResults = new DoubleArray((MAX_VALUES + 1) * MAX_GROUPS);
    private final TornadoExecutionPlan plan;
    private boolean loaded;
    private boolean encoded;

    public DeviceTable(List<String> files, long rows, List<Column> columns, long charsPerString) {
        this.files = List.copyOf(files);
        this.columns = List.copyOf(columns);
        this.rows = rows;
        this.cap = (int) ((rows + Kernels.GROUP - 1) / Kernels.GROUP * Kernels.GROUP);
        this.chunk = Math.min(cap, CHUNK);

        List<Integer> numeric = new ArrayList<>();
        List<CudfType> types = new ArrayList<>();
        List<Integer> stringList = new ArrayList<>();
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
                    stringList.add(c);
                }
            }
        }
        // Packed strings take the long slots after the INT64 columns'.
        this.strings = stringList.size();
        this.tooLong = new IntArray(Math.max(1, strings));
        this.firstString = longs;
        this.stringOf = new int[columns.size()];
        Arrays.fill(stringOf, -1);
        int[] stringColumns = new int[strings];
        for (int s = 0; s < strings; s++) {
            colSlot.set(stringList.get(s), longs + s);
            stringOf[stringList.get(s)] = s;
            stringColumns[s] = columns.get(stringList.get(s)).fileIndex();
        }
        int longSlots = longs + strings;
        if (strings > 0 && Math.max(1024, charsPerString) > Integer.MAX_VALUE - 8) {
            // The device's string bytes are indexed with ints: refuse before anything runs.
            throw new UnsupportedOperationException(
                    "A string column of " + charsPerString + " bytes is beyond the device's 2 GB of string bytes");
        }
        int charsStride = (int) Math.max(1024, charsPerString);

        IntArray intData = new IntArray(Math.max(1, ints * cap));
        this.longData = new LongArray(Math.max(1, longSlots * cap));
        DoubleArray doubleData = new DoubleArray(Math.max(1, doubles * cap));
        // One string column's offsets and bytes at a time: each is read, packed, and its bytes dropped.
        IntArray offsets = new IntArray(Math.max(1, strings > 0 ? cap + 1 : 1));
        ByteArray chars = new ByteArray(Math.max(1, strings > 0 ? charsStride : 1));
        ByteArray valid = new ByteArray(Math.max(1, (long) (numeric.size() + strings) * cap));
        IntArray codes = new IntArray(Math.max(1, strings * cap));
        // A packed string's length, at its long slot.
        ByteArray lengths = new ByteArray(Math.max(1, (long) longSlots * cap));
        this.dict = new LongArray(Math.max(1, strings * Kernels.DICT));
        this.dictSize = new IntArray(Math.max(1, strings));
        DoubleArray partials = new DoubleArray(Kernels.DENSE_BLOCKS * Kernels.SLOTS + 1);
        LongArray keys = new LongArray(MAX_KEYS * chunk);
        DoubleArray values = new DoubleArray((MAX_VALUES + 1) * chunk);
        LongArray outKeys = new LongArray(MAX_KEYS * chunk);
        DoubleArray outResults = new DoubleArray((MAX_VALUES + 1) * chunk);
        // The min and max group-bys write their own groups; they run only for a query that has one.
        LongArray outKeysMin = new LongArray(MAX_KEYS * chunk);
        DoubleArray outResultsMin = new DoubleArray((MAX_VALUES + 1) * chunk);
        LongArray outKeysMax = new LongArray(MAX_KEYS * chunk);
        DoubleArray outResultsMax = new DoubleArray((MAX_VALUES + 1) * chunk);
        KernelContext context = new KernelContext();

        TaskGraph graph =
                new TaskGraph("table")
                        .transferToDevice(DataTransferMode.EVERY_EXECUTION, valueOp, params, pred, predConst, predBits, keyCol, keyString, keyInfo, factorCol,
                                factorA, factorB, dict, dictSize)
                        .transferToDevice(DataTransferMode.FIRST_EXECUTION, lengths, colKind, colSlot, intData, longData, doubleData, offsets, chars,
                                valid, codes, partials, keys, values, outKeys, outResults, groups, groupKeys, groupResults, slots, tooLong,
                                outKeysMin, outResultsMin, outKeysMax, outResultsMax, groupsMin, groupsMax, groupKeysMin, groupResultsMin,
                                groupKeysMax, groupResultsMax);
        // A table of string columns only (a group-key check) has no numeric read: cuDF refuses an empty one.
        if (!numeric.isEmpty()) {
            graph.libraryTask("read", Cudf::readParquetColumns, path, 0, 0, numeric.stream().mapToInt(Integer::intValue).toArray(),
                    types.toArray(new CudfType[0]), rowsHolder, cap, intData, longData, doubleData, valid, false);
        }
        List<String> rowTasks = new ArrayList<>();
        if (strings > 0) {
            for (int s = 0; s < strings; s++) {
                graph.libraryTask("readStrings" + s, Cudf::readParquetStringColumns, path, new int[] {stringColumns[s]}, rowsHolder, cap,
                        offsets, chars, (long) charsStride, valid, numeric.size() + s);
                graph.task("pack" + s, Kernels::packStrings, context, params, offsets, chars, s, longs + s, longData, tooLong, lengths);
                rowTasks.add("pack" + s);
            }
            graph.task("encode", Kernels::encode, context, params, longData, dict, dictSize, codes);
            rowTasks.add("encode");
        }
        graph.task("dense", Kernels::dense, context, params, colKind, colSlot, lengths, pred, predConst, predBits, keyString, keyInfo, factorCol, factorA,
                        factorB, intData, longData, doubleData, codes, partials, valueOp)
                .task("reduce", Kernels::reduceSlots, context, params, partials, slots, valueOp)
                .task("evaluate", Kernels::evaluate, context, params, colKind, colSlot, lengths, pred, predConst, predBits, keyCol, factorCol, factorA,
                        factorB, intData, longData, doubleData, keys, values)
                .libraryTask("aggregate", Cudf::groupAggregateLongs, groupSize, CudfAggregation.SUM.code(), keys, values, chunk, outKeys,
                        outResults, groups)
                .task("collect", Kernels::collectGroups, context, params, groups, outKeys, outResults, MAX_GROUPS, groupKeys, groupResults)
                .libraryTask("aggregateMin", Cudf::groupAggregateLongs, groupSizeMin, CudfAggregation.MIN.code(), keys, values, chunk, outKeysMin,
                        outResultsMin, groupsMin)
                .task("collectMin", Kernels::collectGroups, context, params, groupsMin, outKeysMin, outResultsMin, MAX_GROUPS, groupKeysMin,
                        groupResultsMin)
                .libraryTask("aggregateMax", Cudf::groupAggregateLongs, groupSizeMax, CudfAggregation.MAX.code(), keys, values, chunk, outKeysMax,
                        outResultsMax, groupsMax)
                .task("collectMax", Kernels::collectGroups, context, params, groupsMax, outKeysMax, outResultsMax, MAX_GROUPS, groupKeysMax,
                        groupResultsMax)
                .transferToHost(DataTransferMode.EVERY_EXECUTION, slots, groups, groupKeys, groupResults, tooLong, groupsMin, groupKeysMin,
                        groupResultsMin, groupsMax, groupKeysMax, groupResultsMax)
                .transferToHost(DataTransferMode.UNDER_DEMAND, longData);

        GridScheduler grids = new GridScheduler();
        for (String task : rowTasks) {
            grids.addWorkerGrid("table." + task, grid(cap, Kernels.GROUP));
        }
        grids.addWorkerGrid("table.dense", grid(Kernels.DENSE_BLOCKS * Kernels.DENSE_THREADS, Kernels.DENSE_THREADS));
        grids.addWorkerGrid("table.reduce", grid(Kernels.SLOTS, Kernels.SLOTS));
        grids.addWorkerGrid("table.evaluate", grid(chunk, Kernels.GROUP));
        grids.addWorkerGrid("table.collect", grid(MAX_GROUPS, Kernels.GROUP));
        grids.addWorkerGrid("table.collectMin", grid(MAX_GROUPS, Kernels.GROUP));
        grids.addWorkerGrid("table.collectMax", grid(MAX_GROUPS, Kernels.GROUP));
        this.plan = new TornadoExecutionPlan(graph.snapshot()).withGridScheduler(grids);
    }

    private static WorkerGrid1D grid(int global, int local) {
        WorkerGrid1D grid = new WorkerGrid1D(global);
        grid.setLocalWork(local, 1, 1);
        return grid;
    }

    /**
     * Sums each value expression per group of the rows that pass every predicate.
     *
     * @param predicates (column, operator, group) per bound, operators as in {@link Kernels}; a
     *     group's bounds form a range, ranges of a clause ({@code group >> 16}) are alternatives
     * @param constants one per bound, compared with a column held as a double or an int
     * @param bits one per bound, compared with a column held as a long
     * @param keyColumns the group-key columns, or {@code {-1}} for one group
     * @param factorColumns {@link Kernels#FACTORS} per value: a column, -1 for 1, -2 for none
     */
    public synchronized Result aggregate(int[] predicates, double[] constants, long[] bits, int[] keyColumns, int[] factorColumns, double[] a,
            double[] b) {
        return aggregate(predicates, constants, bits, keyColumns, factorColumns, a, b, new int[factorColumns.length / Kernels.FACTORS]);
    }

    /**
     * As {@link #aggregate(int[], double[], long[], int[], int[], double[], double[])}, each value
     * aggregated by its operation in {@code valueOps} ({@link Kernels#OP_SUM}, {@code OP_MIN} or {@code
     * OP_MAX}); the count is a sum.
     */
    public synchronized Result aggregate(int[] predicates, double[] constants, long[] bits, int[] keyColumns, int[] factorColumns, double[] a,
            double[] b, int[] valueOps) {
        return aggregate(predicates, constants, bits, keyColumns, factorColumns, a, b, valueOps, null, null);
    }

    /**
     * As above, with a range per group key that every value of a numeric key passing the predicates
     * lies in ({@code Long.MIN_VALUE} for none): a key of small span runs on the dense path.
     */
    public synchronized Result aggregate(int[] predicates, double[] constants, long[] bits, int[] keyColumns, int[] factorColumns, double[] a,
            double[] b, int[] valueOps, long[] keyLow, long[] keyHigh) {
        int nPred = constants.length;
        int nValues = factorColumns.length / Kernels.FACTORS;
        int[] keysUsed = Arrays.stream(keyColumns).filter(k -> k >= 0).toArray();
        if (nPred > MAX_PREDICATES || keyColumns.length > MAX_KEYS || nValues > MAX_VALUES || keyColumns.length == 0) {
            throw new IllegalArgumentException("Query beyond the plan's limits");
        }
        if (!loaded) {
            load();
        }
        for (int k : keysUsed) {
            if (stringOf[k] >= 0 && !fits[stringOf[k]]) {
                throw new UnsupportedOperationException("A group-key string column has values longer than 8 bytes");
            }
        }
        // The values, then one more: a count of each group's rows.
        int all = nValues + 1;
        ops = java.util.Arrays.copyOf(valueOps, all);
        ops[nValues] = Kernels.OP_SUM;
        for (int v = 0; v < all; v++) {
            valueOp.set(v, ops[v]);
        }
        for (int i = 0; i < factorColumns.length; i++) {
            factorCol.set(i, factorColumns[i]);
            factorA.set(i, a[i]);
            factorB.set(i, b[i]);
        }
        for (int f = 0; f < Kernels.FACTORS; f++) {
            int at = nValues * Kernels.FACTORS + f;
            factorCol.set(at, f == 0 ? -1 : -2);
            factorA.set(at, 0.0);
            factorB.set(at, f == 0 ? 1.0 : 0.0);
        }
        for (int i = 0; i < 3 * nPred; i++) {
            pred.set(i, predicates[i]);
        }
        for (int i = 0; i < nPred; i++) {
            predConst.set(i, constants[i]);
            predBits.set(i, bits[i]);
        }
        params.set(Kernels.P_ROWS, (int) rows);
        params.set(Kernels.P_CAP, cap);
        params.set(Kernels.P_PREDS, nPred);
        params.set(Kernels.P_VALUES, all);
        params.set(Kernels.P_LOAD, 0);
        params.set(Kernels.P_CHUNK, chunk);
        params.set(Kernels.P_STRINGS, strings);
        params.set(Kernels.P_FIRST_STRING, firstString);
        params.set(Kernels.P_ENCODE, encoded ? 0 : 1);
        encoded = true;
        path.setLength(0);
        rowsHolder[0] = 0;

        long groupsDense = 1;
        boolean dense = true;
        long[] sizes = new long[keysUsed.length];
        long[] lows = new long[keysUsed.length];
        for (int j = 0; j < keysUsed.length && dense; j++) {
            int k = keysUsed[j];
            int s = stringOf[k];
            if (s >= 0 && dictSize.get(s) <= Kernels.DICT) {
                sizes[j] = Math.max(1, dictSize.get(s));
            } else if (s < 0 && keyLow != null && keyLow[j] != Long.MIN_VALUE && keyHigh[j] >= keyLow[j]
                    && keyHigh[j] - keyLow[j] < Kernels.SLOTS) {
                sizes[j] = keyHigh[j] - keyLow[j] + 1;
                lows[j] = keyLow[j];
            } else {
                dense = false;
            }
            groupsDense *= sizes[j];
        }
        dense = dense && groupsDense * all <= Kernels.SLOTS;
        if (dense) {
            Result result = runDense(keysUsed, sizes, lows, (int) groupsDense, nValues);
            if (result != null) {
                return result;
            }
        }
        return runHashed(keyColumns, nValues);
    }

    /** The dense path; null when a numeric key fell outside its range, for the hashed path to answer. */
    private Result runDense(int[] keysUsed, long[] sizes, long[] lows, int groupsDense, int nValues) {
        int all = nValues + 1;
        long mult = 1;
        for (int k = keysUsed.length - 1; k >= 0; k--) {
            int s = stringOf[keysUsed[k]];
            keyString.set(k, s >= 0 ? s : -(keysUsed[k] + 1));
            keyInfo.set(3 * k, mult);
            keyInfo.set(3 * k + 1, lows[k]);
            keyInfo.set(3 * k + 2, sizes[k]);
            mult *= sizes[k];
        }
        params.set(Kernels.P_KEYS, keysUsed.length);
        params.set(Kernels.P_MODE, Kernels.DENSE);
        params.set(Kernels.P_CHUNK_ROWS, 0);
        groupSize[0] = 0;
        groupSize[1] = 1;
        groupSize[2] = 1;
        groupSizeMin[0] = 0;
        groupSizeMax[0] = 0;
        plan.execute();
        if (slots.get(Kernels.SLOTS) != 0) {
            return null;
        }

        List<Integer> live = new ArrayList<>();
        for (int g = 0; g < groupsDense; g++) {
            if (slots.get(g * all + nValues) > 0) {
                live.add(g);
            }
        }
        int nKeys = Math.max(1, keysUsed.length);
        long[][] keys = new long[nKeys][live.size()];
        double[][] sums = new double[all][live.size()];
        for (int j = 0; j < live.size(); j++) {
            int g = live.get(j);
            for (int k = 0; k < keysUsed.length; k++) {
                int s = stringOf[keysUsed[k]];
                long code = (g / keyInfo.get(3 * k)) % sizes[k];
                keys[k][j] = s >= 0 ? dict.get(s * Kernels.DICT + (int) code) : lows[k] + code;
            }
            for (int v = 0; v < all; v++) {
                sums[v][j] = slots.get(g * all + v);
            }
        }
        return new Result(live.size(), keys, sums);
    }

    private Result runHashed(int[] keyColumns, int nValues) {
        int all = nValues + 1;
        int nKeys = keyColumns.length;
        for (int k = 0; k < nKeys; k++) {
            keyCol.set(k, keyColumns[k]);
        }
        params.set(Kernels.P_KEYS, nKeys);
        params.set(Kernels.P_MODE, Kernels.HASHED);
        Map<List<Long>, double[]> merged = new LinkedHashMap<>();
        for (long offset = 0; offset < rows; offset += chunk) {
            int chunkRows = (int) Math.min(chunk, rows - offset);
            params.set(Kernels.P_OFFSET, (int) offset);
            params.set(Kernels.P_CHUNK_ROWS, chunkRows);
            boolean anyMin = java.util.Arrays.stream(ops).anyMatch(op -> op == Kernels.OP_MIN);
            boolean anyMax = java.util.Arrays.stream(ops).anyMatch(op -> op == Kernels.OP_MAX);
            groupSize[0] = chunkRows;
            groupSize[1] = nKeys;
            groupSize[2] = all;
            groupSizeMin[0] = anyMin ? chunkRows : 0;
            groupSizeMin[1] = nKeys;
            groupSizeMin[2] = all;
            groupSizeMax[0] = anyMax ? chunkRows : 0;
            groupSizeMax[1] = nKeys;
            groupSizeMax[2] = all;
            plan.execute();
            params.set(Kernels.P_ENCODE, 0);
            int n = groups.get(0);
            if (n > MAX_GROUPS) {
                throw new IllegalStateException(n + " groups in a chunk, beyond " + MAX_GROUPS);
            }
            for (int g = 0; g < n; g++) {
                if (groupKeys.get(g) == Kernels.SENTINEL) {
                    continue;
                }
                List<Long> key = new ArrayList<>(nKeys);
                for (int k = 0; k < nKeys; k++) {
                    key.add(groupKeys.get(k * MAX_GROUPS + g));
                }
                double[] sums = merged.computeIfAbsent(key, x -> initial(all));
                for (int v = 0; v < all; v++) {
                    if (ops[v] == Kernels.OP_SUM) {
                        sums[v] += groupResults.get(v * MAX_GROUPS + g);
                    }
                }
            }
            mergeExtreme(merged, groupsMin, groupKeysMin, groupResultsMin, Kernels.OP_MIN, nKeys, all);
            mergeExtreme(merged, groupsMax, groupKeysMax, groupResultsMax, Kernels.OP_MAX, nKeys, all);
        }
        long[][] keys = new long[nKeys][merged.size()];
        double[][] sums = new double[all][merged.size()];
        int j = 0;
        for (Map.Entry<List<Long>, double[]> e : merged.entrySet()) {
            for (int k = 0; k < nKeys; k++) {
                keys[k][j] = e.getKey().get(k);
            }
            for (int v = 0; v < all; v++) {
                sums[v][j] = e.getValue()[v];
            }
            j++;
        }
        return new Result(merged.size(), keys, sums);
    }

    /** A group's aggregates before any row: each value's operation's empty value. */
    private double[] initial(int all) {
        double[] values = new double[all];
        for (int v = 0; v < all; v++) {
            values[v] = Kernels.initial(ops[v]);
        }
        return values;
    }

    /** One chunk's min or max group-by folded into the merged groups, for the values of that operation. */
    private void mergeExtreme(Map<List<Long>, double[]> merged, IntArray groupCount, LongArray keys, DoubleArray results, int op, int nKeys,
            int all) {
        int n = groupCount.get(0);
        if (n > MAX_GROUPS) {
            throw new IllegalStateException(n + " groups in a chunk, beyond " + MAX_GROUPS);
        }
        for (int g = 0; g < n; g++) {
            if (keys.get(g) == Kernels.SENTINEL) {
                continue;
            }
            List<Long> key = new ArrayList<>(nKeys);
            for (int k = 0; k < nKeys; k++) {
                key.add(keys.get(k * MAX_GROUPS + g));
            }
            double[] values = merged.computeIfAbsent(key, x -> initial(all));
            for (int v = 0; v < all; v++) {
                if (ops[v] == op) {
                    values[v] = Kernels.combine(op, values[v], results.get(v * MAX_GROUPS + g));
                }
            }
        }
    }

    /** Reads the files, packs the strings, and builds each string column's dictionary on the host. */
    private void load() {
        params.set(Kernels.P_ROWS, (int) rows);
        params.set(Kernels.P_CAP, cap);
        params.set(Kernels.P_LOAD, 1);
        params.set(Kernels.P_MODE, 0);
        params.set(Kernels.P_ENCODE, 0);
        params.set(Kernels.P_STRINGS, strings);
        params.set(Kernels.P_FIRST_STRING, firstString);
        params.set(Kernels.P_CHUNK, chunk);
        params.set(Kernels.P_CHUNK_ROWS, 0);
        groupSize[0] = 0;
        groupSize[1] = 1;
        groupSize[2] = 1;
        groupSizeMin[0] = 0;
        groupSizeMin[1] = 1;
        groupSizeMin[2] = 1;
        groupSizeMax[0] = 0;
        groupSizeMax[1] = 1;
        groupSizeMax[2] = 1;
        path.setLength(0);
        path.append(String.join("\n", files));
        rowsHolder[0] = rows;
        TornadoExecutionResult result = plan.execute();
        loaded = true;
        fits = new boolean[strings];
        for (int s = 0; s < strings; s++) {
            fits[s] = tooLong.get(s) == 0;
        }
        if (strings == 0) {
            return;
        }
        result.transferToHost(longData);
        for (int s = 0; s < strings; s++) {
            Set<Long> distinct = new LinkedHashSet<>();
            int base = (firstString + s) * cap;
            for (int i = 0; i < rows && distinct.size() <= Kernels.DICT; i++) {
                distinct.add(longData.get(base + i));
            }
            long[] sorted = distinct.stream().mapToLong(Long::longValue).sorted().toArray();
            dictSize.set(s, sorted.length);
            for (int d = 0; d < Math.min(sorted.length, Kernels.DICT); d++) {
                dict.set(s * Kernels.DICT + d, sorted[d]);
            }
        }
    }

    /** Whether every value of the column (a packed string) fits in 8 bytes; loads the table first. */
    public synchronized boolean fits(int column) {
        if (!loaded) {
            load();
        }
        return stringOf[column] < 0 || fits[stringOf[column]];
    }

    public long rows() {
        return rows;
    }

    public List<Column> columns() {
        return columns;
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
