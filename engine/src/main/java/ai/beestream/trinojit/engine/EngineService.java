package ai.beestream.trinojit.engine;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Function;

/**
 * The engine as a function of JDK types only, so a Trino plugin, whose class loader cannot see
 * TornadoVM, can call it: the plugin loads this class from the system class loader and talks to
 * it in maps, lists and arrays.
 *
 * <p>Request {@code op=aggregate}: {@code table} (a key naming one snapshot), {@code files}
 * (List&lt;String&gt;), {@code rows} (Long), {@code columns} (List&lt;int[]{fileIndex, kind}&gt;, kind
 * the {@link DeviceTable.Kind} ordinal), {@code chars} (Long, bytes a string column may decode to),
 * then the query: {@code predicates} int[] (column, operator, group per bound), {@code constants}
 * double[], {@code bits} long[], {@code keys} int[], {@code
 * factors} int[], {@code a} double[], {@code b} double[], all over indices into {@code columns}.
 * Reply: {@code groups} Integer, {@code keys} long[][], {@code sums} double[][].
 *
 * <p>Request {@code op=fits}: the table and {@code columns} as above, the first a string column.
 * Reply: {@code fits} Boolean, whether all its values fit in 8 bytes with no zero byte, and so
 * can be a group key or be compared packed.
 *
 * <p>The device keeps one table at a time: its columns stay resident across queries, and a query
 * needing a column it lacks rebuilds it with the union.
 */
public final class EngineService implements Function<Map<String, Object>, Map<String, Object>> {

    private static final Object LOCK = new Object();
    private static String residentKey;
    private static List<List<Integer>> residentColumns = List.of();
    private static DeviceTable resident;

    @Override
    @SuppressWarnings("unchecked")
    public Map<String, Object> apply(Map<String, Object> request) {
        String op = (String) request.get("op");
        if ("join".equals(op)) {
            synchronized (LOCK) {
                return join(request);
            }
        }
        if ("strings".equals(op)) {
            synchronized (LOCK) {
                return strings(request);
            }
        }
        if ("unique".equals(op)) {
            synchronized (LOCK) {
                return unique(request);
            }
        }
        if (!"aggregate".equals(op) && !"fits".equals(op)) {
            throw new IllegalArgumentException("Unknown op " + op);
        }
        String key = (String) request.get("table");
        List<String> files = (List<String>) request.get("files");
        long rows = (Long) request.get("rows");
        List<int[]> columns = (List<int[]>) request.get("columns");
        long chars = (Long) request.get("chars");
        synchronized (LOCK) {
            // The resident table's column list, extended by any column this query adds.
            List<List<Integer>> wanted = new ArrayList<>(key.equals(residentKey) ? residentColumns : List.of());
            Set<List<Integer>> have = new LinkedHashSet<>(wanted);
            int[] map = new int[columns.size()];
            for (int c = 0; c < columns.size(); c++) {
                List<Integer> column = List.of(columns.get(c)[0], columns.get(c)[1]);
                if (have.add(column)) {
                    wanted.add(column);
                }
                map[c] = wanted.indexOf(column);
            }
            // A string column may decode to more bytes than guessed: each failed load names what it
            // needed, and the table is built again at that size, as often as columns need more.
            long size = Math.max(chars, CHARS.getOrDefault(key, 0L));
            for (int attempt = 0; ; attempt++) {
                try {
                    if (resident == null || !key.equals(residentKey) || wanted.size() != residentColumns.size()) {
                        drop();
                        List<DeviceTable.Column> spec = new ArrayList<>();
                        for (List<Integer> column : wanted) {
                            spec.add(new DeviceTable.Column(column.get(0), DeviceTable.Kind.values()[column.get(1)]));
                        }
                        resident = new DeviceTable(files, rows, spec, size);
                        residentKey = key;
                        residentColumns = wanted;
                    }
                    Map<String, Object> reply = new HashMap<>();
                    if ("fits".equals(op)) {
                        // Planning asks whether a string column can be a group key or be compared packed.
                        reply.put("fits", resident.fits(map[0]));
                        return reply;
                    }
                    DeviceTable.Result result = run(request, map);
                    reply.put("groups", result.groups());
                    reply.put("keys", result.keys());
                    reply.put("sums", result.sums());
                    return reply;
                } catch (RuntimeException | OutOfMemoryError failure) {
                    // Never keep a table whose load or query failed: its columns may not hold the data.
                    drop();
                    long needed = charsNeeded(failure);
                    if (attempt >= MAX_ATTEMPTS) {
                        throw failure;
                    }
                    if (needed >= 0 && needed >= size) {
                        size = needed + needed / 8;
                        CHARS.merge(key, size, Math::max);
                    } else if (!freeJoins()) {
                        throw failure;
                    }
                }
            }
        }
    }

    /** Loads a table may take, each with more string bytes than the last. */
    private static final int MAX_ATTEMPTS = 8;

    /** Per table, the string bytes a column was last found to need. */
    private static final Map<String, Long> CHARS = new HashMap<>();

    private static void drop() {
        DeviceTable table = resident;
        resident = null;
        residentKey = null;
        residentColumns = List.of();
        if (table != null) {
            try {
                table.close();
            } catch (RuntimeException ignored) {
                // The table is gone either way.
            }
        }
    }

    // The resident join: its tables and key columns, and the columns it holds of each side.
    private static String joinKey;
    private static List<List<Integer>> joinProbeColumns = List.of();
    private static List<List<Integer>> joinBuildColumns = List.of();
    private static JoinTable joinTable;

    /** Per join, the matched rows its output buffers were last found to need. */
    private static final Map<String, Integer> OUT_CAP = new HashMap<>();

    private static final int DEFAULT_OUT_CAP = 1 << 22;

    private static final java.util.regex.Pattern KEPT = java.util.regex.Pattern.compile("kept (\\d+) rows but capacity is");

    /** Joins kept on the device besides the current one, least recently used first: a query of two joins keeps both. */
    private record ParkedJoin(JoinTable table, List<List<Integer>> probe, List<List<Integer>> build) {}

    private static final Map<String, ParkedJoin> PARKED = new java.util.LinkedHashMap<>(4, 0.75f, true);

    /** Joins resident at once, the current one included. */
    private static final int MAX_JOINS = 3;

    /** Makes the join of this key current: parks the current one, and takes this one from the parked when there. */
    private static void select(String key) {
        if (key.equals(joinKey)) {
            return;
        }
        if (joinTable != null) {
            PARKED.put(joinKey, new ParkedJoin(joinTable, joinProbeColumns, joinBuildColumns));
            joinTable = null;
            joinKey = null;
            joinProbeColumns = List.of();
            joinBuildColumns = List.of();
        }
        ParkedJoin parked = PARKED.remove(key);
        if (parked != null) {
            joinTable = parked.table();
            joinKey = key;
            joinProbeColumns = parked.probe();
            joinBuildColumns = parked.build();
        }
        java.util.Iterator<Map.Entry<String, ParkedJoin>> eldest = PARKED.entrySet().iterator();
        while (PARKED.size() > MAX_JOINS - 1 && eldest.hasNext()) {
            JoinTable table = eldest.next().getValue().table();
            eldest.remove();
            try {
                table.close();
            } catch (RuntimeException ignored) {
                // Gone either way.
            }
        }
    }

    /**
     * Frees every join, current and parked, for a table that failed to load or query: device memory
     * or the host's direct memory (TornadoVM's arrays live off the heap), perhaps. False when there
     * was none to free.
     */
    private static boolean freeJoins() {
        boolean any = joinTable != null;
        dropJoin();
        any |= dropParked();
        if (any) {
            reclaim();
        }
        return any;
    }

    /** Lets the collector release the off-heap memory of the arrays just dropped. */
    private static void reclaim() {
        System.gc();
    }

    /** Frees every parked join: the device's memory, perhaps, for the current one. */
    private static boolean dropParked() {
        boolean any = !PARKED.isEmpty();
        for (ParkedJoin parked : PARKED.values()) {
            try {
                parked.table().close();
            } catch (RuntimeException ignored) {
                // Gone either way.
            }
        }
        PARKED.clear();
        return any;
    }

    private static void dropJoin() {
        JoinTable table = joinTable;
        joinTable = null;
        joinKey = null;
        joinProbeColumns = List.of();
        joinBuildColumns = List.of();
        if (table != null) {
            try {
                table.close();
            } catch (RuntimeException ignored) {
                // The table is gone either way.
            }
        }
    }

    /** The resident columns extended by the request's; {@code map} receives each request column's place. */
    private static List<List<Integer>> union(List<List<Integer>> resident, List<int[]> columns, int[] map) {
        List<List<Integer>> wanted = new ArrayList<>(resident);
        for (int c = 0; c < columns.size(); c++) {
            List<Integer> column = List.of(columns.get(c)[0], columns.get(c)[1]);
            if (!wanted.contains(column)) {
                wanted.add(column);
            }
            map[c] = wanted.indexOf(column);
        }
        return wanted;
    }

    private static List<DeviceTable.Column> spec(List<List<Integer>> columns) {
        List<DeviceTable.Column> spec = new ArrayList<>();
        for (List<Integer> column : columns) {
            spec.add(new DeviceTable.Column(column.get(0), DeviceTable.Kind.values()[column.get(1)]));
        }
        return spec;
    }

    /**
     * Request {@code op=join}: per side ({@code probe}, {@code build}) its {@code Table}, {@code Files},
     * {@code Rows}, {@code Columns}, {@code Key} (an index into its columns) and its {@code
     * Predicates}, {@code Constants} and {@code Bits}; {@code chars}; then {@code outputs}, {@code
     * factors}, {@code a}, {@code b}, {@code flags}, {@code flagConstants}, {@code flagBits}, over the
     * pair's columns: the probe's, then the build's. Reply: {@code rows} Integer, {@code doubles}
     * double[][], {@code longs} long[][], and {@code fits} boolean[], per output whether a packed
     * string column has every value whole.
     */
    @SuppressWarnings("unchecked")
    private static Map<String, Object> join(Map<String, Object> request) {
        String probeTable = (String) request.get("probeTable");
        String buildTable = (String) request.get("buildTable");
        List<int[]> probeColumns = (List<int[]>) request.get("probeColumns");
        List<int[]> buildColumns = (List<int[]>) request.get("buildColumns");
        int probeKey = (Integer) request.get("probeKey");
        int buildKey = (Integer) request.get("buildKey");
        long probeRows = (Long) request.get("probeRows");
        // A build of arrays (another join's rows) holds exactly the request's columns, at a capacity
        // that grows to the largest build seen.
        List<Object> buildArrays = (List<Object>) request.get("buildArrays");
        String key = probeTable + "|" + buildTable + "|" + probeColumns.get(probeKey)[0] + "|" + buildColumns.get(buildKey)[0];
        if (buildArrays != null) {
            StringBuilder kinds = new StringBuilder();
            for (int[] column : buildColumns) {
                kinds.append(column[1]);
            }
            key = probeTable + "|arrays:" + kinds + "|" + probeColumns.get(probeKey)[0] + "|" + buildKey;
        }
        select(key);
        boolean same = key.equals(joinKey);
        int[] probeMap = new int[probeColumns.size()];
        int[] buildMap = new int[buildColumns.size()];
        List<List<Integer>> probeWanted = union(same ? joinProbeColumns : List.of(), probeColumns, probeMap);
        List<List<Integer>> buildWanted = union(same && buildArrays == null ? joinBuildColumns : List.of(), buildColumns, buildMap);
        if (buildArrays != null) {
            // Columns of arrays are positional: no union, no merging of equal-looking columns.
            buildWanted = new ArrayList<>();
            for (int c = 0; c < buildColumns.size(); c++) {
                buildWanted.add(List.of(c, buildColumns.get(c)[1]));
                buildMap[c] = c;
            }
        }
        int hostRows = buildArrays == null ? 0 : ((Long) request.get("buildRows")).intValue();
        int nRequest = probeColumns.size();
        int nResident = probeWanted.size();
        java.util.function.IntUnaryOperator pair = c -> c < 0 ? c : c < nRequest ? probeMap[c] : nResident + buildMap[c - nRequest];

        int[] outputs = ((int[]) request.get("outputs")).clone();
        for (int o = 0; o < outputs.length; o += 3) {
            if (outputs[o] == 2 || outputs[o] == 3) {
                outputs[o + 1] = pair.applyAsInt(outputs[o + 1]);
            }
        }
        int[] factors = ((int[]) request.get("factors")).clone();
        for (int i = 0; i < factors.length; i++) {
            factors[i] = pair.applyAsInt(factors[i]);
        }
        int[] flags = ((int[]) request.get("flags")).clone();
        for (int i = 0; i < flags.length; i += 3) {
            flags[i] = pair.applyAsInt(flags[i]);
        }
        int[] probePredicates = remap((int[]) request.get("probePredicates"), probeMap, 3);
        int[] buildPredicates = remap((int[]) request.get("buildPredicates"), buildMap, 3);

        long size = Math.max((Long) request.get("chars"), CHARS.getOrDefault(key, 0L));
        int outCap = OUT_CAP.getOrDefault(key, DEFAULT_OUT_CAP);
        for (int attempt = 0; ; attempt++) {
            try {
                if (joinTable == null || !key.equals(joinKey) || probeWanted.size() != joinProbeColumns.size()
                        || buildWanted.size() != joinBuildColumns.size() || joinTable.outCap() < Math.min(outCap, probeRows)
                        || (buildArrays != null && joinTable.buildCapacity() < hostRows)) {
                    dropJoin();
                    long buildCapacity = buildArrays == null ? (Long) request.get("buildRows") : Math.max(1, hostRows + hostRows / 4);
                    joinTable = new JoinTable((List<String>) request.get("probeFiles"), probeRows, spec(probeWanted), probeMap[probeKey],
                            buildArrays == null ? (List<String>) request.get("buildFiles") : null, buildCapacity, spec(buildWanted),
                            buildMap[buildKey], size, outCap);
                    joinKey = key;
                    joinProbeColumns = probeWanted;
                    joinBuildColumns = buildWanted;
                }
                if (buildArrays != null) {
                    joinTable.setBuild(buildArrays, hostRows);
                }
                JoinTable.Result result = joinTable.join(probePredicates, (double[]) request.get("probeConstants"),
                        remapBits((int[]) request.get("probePredicates"), (long[]) request.get("probeBits"), probeMap),
                        buildPredicates, (double[]) request.get("buildConstants"),
                        remapBits((int[]) request.get("buildPredicates"), (long[]) request.get("buildBits"), buildMap), outputs, factors,
                        (double[]) request.get("a"), (double[]) request.get("b"), flags, (double[]) request.get("flagConstants"),
                        (long[]) request.get("flagBits"));
                boolean[] fits = new boolean[outputs.length / 3];
                for (int o = 0; o < fits.length; o++) {
                    fits[o] = true;
                    int c = outputs[3 * o + 1];
                    if (outputs[3 * o] == 2) {
                        boolean probe = c < nResident;
                        List<Integer> column = probe ? probeWanted.get(c) : buildWanted.get(c - nResident);
                        if (column.get(1) == DeviceTable.Kind.PACKED_STRING.ordinal()) {
                            fits[o] = joinTable.fits(probe, probe ? c : c - nResident);
                        }
                    }
                }
                Map<String, Object> reply = new HashMap<>();
                reply.put("rows", result.rows());
                reply.put("doubles", result.doubles());
                reply.put("longs", result.longs());
                reply.put("fits", fits);
                return reply;
            } catch (RuntimeException | OutOfMemoryError failure) {
                // Never keep a join whose load or query failed.
                dropJoin();
                if (attempt >= MAX_ATTEMPTS) {
                    throw failure;
                }
                long needed = charsNeeded(failure);
                long kept = keptRows(failure);
                if (needed >= size) {
                    size = needed + needed / 8;
                    CHARS.merge(key, size, Math::max);
                } else if (kept > outCap) {
                    outCap = (int) Math.min(probeRows, kept + kept / 4);
                    OUT_CAP.put(key, outCap);
                } else if (dropParked()) {
                    // Memory, perhaps: free the other joins and try once more.
                    reclaim();
                } else if (resident != null) {
                    // Memory, perhaps: free the aggregation's table and try once more.
                    drop();
                    reclaim();
                } else {
                    throw failure;
                }
            }
        }
    }

    /** The rows a compaction kept, when its capacity is why the query failed, else -1. */
    private static long keptRows(Throwable failure) {
        for (Throwable t = failure; t != null; t = t.getCause()) {
            java.util.regex.Matcher m = KEPT.matcher(String.valueOf(t.getMessage()));
            if (m.find()) {
                return Long.parseLong(m.group(1));
            }
        }
        return -1;
    }

    /**
     * Request {@code op=strings}: {@code files}, {@code rows}, {@code column} (its index in the files),
     * {@code chars}. Reply: {@code offsets} int[] (rows + 1) and {@code bytes} byte[], the column's
     * values in the order the files hold them, which is the order a join's build rows are numbered.
     */
    @SuppressWarnings("unchecked")
    private static Map<String, Object> strings(Map<String, Object> request) {
        List<String> files = (List<String>) request.get("files");
        long rows = (Long) request.get("rows");
        int column = (Integer) request.get("column");
        long size = (Long) request.get("chars");
        for (int attempt = 0; ; attempt++) {
            try {
                return StringColumn.read(files, rows, column, size);
            } catch (RuntimeException failure) {
                long needed = charsNeeded(failure);
                if (needed < size || attempt >= MAX_ATTEMPTS) {
                    throw failure;
                }
                size = needed + needed / 8;
            }
        }
    }

    /** Request {@code op=unique}: {@code files}, {@code rows}, {@code columns} (one integer column). Reply: {@code unique} Boolean. */
    @SuppressWarnings("unchecked")
    private static Map<String, Object> unique(Map<String, Object> request) {
        List<String> files = (List<String>) request.get("files");
        long rows = (Long) request.get("rows");
        List<int[]> columns = (List<int[]>) request.get("columns");
        List<DeviceTable.Column> spec = List.of(new DeviceTable.Column(columns.get(0)[0], DeviceTable.Kind.values()[columns.get(0)[1]]));
        try (JoinTable table = new JoinTable(files, rows, spec, 0, files, rows, spec, 0, 1024, 1)) {
            Map<String, Object> reply = new HashMap<>();
            reply.put("unique", !table.duplicateKeys());
            return reply;
        }
    }

    /** A bound's bits with the other column of a column comparison mapped as its columns are. */
    private static long[] remapBits(int[] predicates, long[] bits, int[] map) {
        long[] out = bits.clone();
        for (int p = 0; p < out.length; p++) {
            if ((predicates[3 * p + 1] & Kernels.COLUMN) != 0) {
                out[p] = map[(int) out[p]];
            }
        }
        return out;
    }

    private static DeviceTable.Result run(Map<String, Object> request, int[] map) {
        return resident.aggregate(
                            remap((int[]) request.get("predicates"), map, 3),
                            (double[]) request.get("constants"),
                            remapBits((int[]) request.get("predicates"), (long[]) request.get("bits"), map),
                            remap((int[]) request.get("keys"), map, 1),
                            remap((int[]) request.get("factors"), map, 1),
                            (double[]) request.get("a"),
                            (double[]) request.get("b"),
                            request.containsKey("ops")
                                    ? (int[]) request.get("ops")
                                    : new int[((int[]) request.get("factors")).length / Kernels.FACTORS],
                            (long[]) request.get("keyLow"),
                            (long[]) request.get("keyHigh"));
    }

    private static final java.util.regex.Pattern CHARS_NEEDED = java.util.regex.Pattern.compile("decodes to (\\d+) bytes, beyond");

    /** The bytes a string column needed, when that is why the load failed, else -1. */
    private static long charsNeeded(Throwable failure) {
        for (Throwable t = failure; t != null; t = t.getCause()) {
            java.util.regex.Matcher m = CHARS_NEEDED.matcher(String.valueOf(t.getMessage()));
            if (m.find()) {
                return Long.parseLong(m.group(1));
            }
        }
        return -1;
    }

    /** Column indices of the request mapped to the resident table's; negatives stay. */
    private static int[] remap(int[] values, int[] map, int stride) {
        int[] out = values.clone();
        for (int i = 0; i < out.length; i += stride) {
            if (out[i] >= 0) {
                out[i] = map[out[i]];
            }
        }
        return out;
    }
}
