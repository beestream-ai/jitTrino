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
 * then the query: {@code predicates} int[], {@code constants} double[], {@code keys} int[], {@code
 * factors} int[], {@code a} double[], {@code b} double[], all over indices into {@code columns}.
 * Reply: {@code groups} Integer, {@code keys} long[][], {@code sums} double[][].
 *
 * <p>Request {@code op=fits}: the table and {@code columns} as above, the first a string column.
 * Reply: {@code fits} Boolean, whether all its values fit in 8 bytes and so can be a group key.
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
        if ("scan".equals(op)) {
            synchronized (LOCK) {
                return FileScan.scan((String) request.get("file"), (List<int[]>) request.get("columns"), (Long) request.get("chars"));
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
            if (resident == null || !key.equals(residentKey) || wanted.size() != residentColumns.size()) {
                if (resident != null) {
                    resident.close();
                    resident = null;
                }
                // Until the new table exists there is none: a failed build leaves nothing stale.
                residentKey = null;
                residentColumns = List.of();
                List<DeviceTable.Column> spec = new ArrayList<>();
                for (List<Integer> column : wanted) {
                    spec.add(new DeviceTable.Column(column.get(0), DeviceTable.Kind.values()[column.get(1)]));
                }
                resident = new DeviceTable(files, rows, spec, chars);
                residentKey = key;
                residentColumns = wanted;
            }
            if ("fits".equals(op)) {
                // Planning asks whether a string column can be a group key: every value in 8 bytes.
                boolean fits;
                try {
                    fits = resident.fits(map[0]);
                } catch (RuntimeException failure) {
                    long needed = charsNeeded(failure);
                    resident.close();
                    resident = null;
                    residentKey = null;
                    residentColumns = List.of();
                    if (needed < 0) {
                        throw failure;
                    }
                    List<DeviceTable.Column> spec = new ArrayList<>();
                    for (List<Integer> column : wanted) {
                        spec.add(new DeviceTable.Column(column.get(0), DeviceTable.Kind.values()[column.get(1)]));
                    }
                    resident = new DeviceTable(files, rows, spec, needed + needed / 8);
                    residentKey = key;
                    residentColumns = wanted;
                    fits = resident.fits(map[0]);
                }
                Map<String, Object> reply = new HashMap<>();
                reply.put("fits", fits);
                return reply;
            }
            DeviceTable.Result result;
            try {
                result = run(request, map);
            } catch (RuntimeException failure) {
                // A string column decoded to more bytes than guessed: rebuild at the exact size.
                long needed = charsNeeded(failure);
                resident.close();
                resident = null;
                residentKey = null;
                residentColumns = List.of();
                if (needed < 0) {
                    throw failure;
                }
                List<DeviceTable.Column> spec = new ArrayList<>();
                for (List<Integer> column : wanted) {
                    spec.add(new DeviceTable.Column(column.get(0), DeviceTable.Kind.values()[column.get(1)]));
                }
                resident = new DeviceTable(files, rows, spec, needed + needed / 8);
                residentKey = key;
                residentColumns = wanted;
                result = run(request, map);
            }
            Map<String, Object> reply = new HashMap<>();
            reply.put("groups", result.groups());
            reply.put("keys", result.keys());
            reply.put("sums", result.sums());
            return reply;
        }
    }

    private static DeviceTable.Result run(Map<String, Object> request, int[] map) {
        return resident.aggregate(
                            remap((int[]) request.get("predicates"), map, true),
                            (double[]) request.get("constants"),
                            remap((int[]) request.get("keys"), map, false),
                            remap((int[]) request.get("factors"), map, false),
                            (double[]) request.get("a"),
                            (double[]) request.get("b"));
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
    private static int[] remap(int[] values, int[] map, boolean pairs) {
        int[] out = values.clone();
        for (int i = 0; i < out.length; i += pairs ? 2 : 1) {
            if (out[i] >= 0) {
                out[i] = map[out[i]];
            }
        }
        return out;
    }
}
