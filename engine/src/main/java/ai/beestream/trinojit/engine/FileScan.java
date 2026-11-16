package ai.beestream.trinojit.engine;

import uk.ac.manchester.tornado.api.TaskGraph;
import uk.ac.manchester.tornado.api.TornadoExecutionPlan;
import uk.ac.manchester.tornado.api.enums.DataTransferMode;
import uk.ac.manchester.tornado.api.types.arrays.ByteArray;
import uk.ac.manchester.tornado.api.types.arrays.DoubleArray;
import uk.ac.manchester.tornado.api.types.arrays.IntArray;
import uk.ac.manchester.tornado.api.types.arrays.LongArray;
import uk.ac.manchester.tornado.cudf.Cudf;
import uk.ac.manchester.tornado.cudf.enums.CudfType;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * Columns of one Parquet file decoded on the device and returned to the host, nulls included:
 * the scan a connector falls back to when a query does not push its aggregation down.
 */
final class FileScan {

    /** Column kinds a scan returns. */
    static final int INT = 0;
    static final int LONG = 1;
    static final int DOUBLE = 2;
    static final int STRING = 3;

    /**
     * Reads {@code columns} ({fileIndex, kind} each) of {@code file}. Reply: {@code rows} Long, and
     * per column {@code col<i>} an int[], long[] or double[] (for a string column {@code
     * offsets<i>} int[] of rows + 1 and {@code chars<i>} byte[]), with {@code valid<i>} byte[].
     */
    static Map<String, Object> scan(String file, List<int[]> columns, long charsGuess) {
        long rows = Cudf.parquetMetadata(file)[0];
        int n = (int) rows;
        int stride = Math.max(1, n);
        List<Integer> numeric = new ArrayList<>();
        List<CudfType> types = new ArrayList<>();
        List<Integer> stringColumns = new ArrayList<>();
        int ints = 0;
        int longs = 0;
        int doubles = 0;
        int[][] slot = new int[columns.size()][];
        for (int c = 0; c < columns.size(); c++) {
            int[] col = columns.get(c);
            switch (col[1]) {
                case INT -> {
                    slot[c] = new int[] {INT, ints++, numeric.size()};
                    numeric.add(col[0]);
                    types.add(CudfType.INT32);
                }
                case LONG -> {
                    slot[c] = new int[] {LONG, longs++, numeric.size()};
                    numeric.add(col[0]);
                    types.add(CudfType.INT64);
                }
                case DOUBLE -> {
                    slot[c] = new int[] {DOUBLE, doubles++, numeric.size()};
                    numeric.add(col[0]);
                    types.add(CudfType.FLOAT64);
                }
                default -> {
                    slot[c] = new int[] {STRING, stringColumns.size(), -1};
                    stringColumns.add(col[0]);
                }
            }
        }
        long charsStride = Math.max(1024, charsGuess);
        while (true) {
            IntArray intData = new IntArray(Math.max(1, ints * stride));
            LongArray longData = new LongArray(Math.max(1, longs * stride));
            DoubleArray doubleData = new DoubleArray(Math.max(1, doubles * stride));
            ByteArray valid = new ByteArray(Math.max(1, (long) columns.size() * stride));
            IntArray offsets = new IntArray(Math.max(1, stringColumns.size() * (stride + 1)));
            ByteArray chars = new ByteArray(Math.max(1, stringColumns.size() * charsStride));
            StringBuilder path = new StringBuilder(file);
            long[] rowsHolder = {rows};
            TaskGraph graph = new TaskGraph("scan").transferToDevice(DataTransferMode.FIRST_EXECUTION, intData, longData, doubleData,
                    valid, offsets, chars);
            if (!numeric.isEmpty()) {
                graph.libraryTask("read", Cudf::readParquetColumns, path, 0, 0, numeric.stream().mapToInt(Integer::intValue).toArray(),
                        types.toArray(new CudfType[0]), rowsHolder, stride, intData, longData, doubleData, valid, true);
            }
            if (!stringColumns.isEmpty()) {
                graph.libraryTask("readStrings", Cudf::readParquetStringColumns, path,
                        stringColumns.stream().mapToInt(Integer::intValue).toArray(), rowsHolder, stride, offsets, chars, charsStride, valid,
                        numeric.size());
            }
            graph.transferToHost(DataTransferMode.EVERY_EXECUTION, intData, longData, doubleData, valid, offsets, chars);
            try (TornadoExecutionPlan plan = new TornadoExecutionPlan(graph.snapshot())) {
                plan.execute();
                plan.freeDeviceMemory();
            } catch (RuntimeException failure) {
                long needed = needed(failure);
                if (needed > charsStride) {
                    charsStride = needed;
                    continue;
                }
                throw failure;
            } catch (Exception e) {
                throw new IllegalStateException(e);
            }
            Map<String, Object> reply = new HashMap<>();
            reply.put("rows", rows);
            for (int c = 0; c < columns.size(); c++) {
                int kind = slot[c][0];
                int s = slot[c][1];
                // Numeric validity is at the read index; string validity after the numeric columns'.
                int validSlot = kind == STRING ? numeric.size() + s : slot[c][2];
                byte[] v = new byte[n];
                for (int i = 0; i < n; i++) {
                    v[i] = valid.get((long) validSlot * stride + i);
                }
                reply.put("valid" + c, v);
                switch (kind) {
                    case INT -> {
                        int[] out = new int[n];
                        for (int i = 0; i < n; i++) {
                            out[i] = intData.get(s * stride + i);
                        }
                        reply.put("col" + c, out);
                    }
                    case LONG -> {
                        long[] out = new long[n];
                        for (int i = 0; i < n; i++) {
                            out[i] = longData.get(s * stride + i);
                        }
                        reply.put("col" + c, out);
                    }
                    case DOUBLE -> {
                        double[] out = new double[n];
                        for (int i = 0; i < n; i++) {
                            out[i] = doubleData.get(s * stride + i);
                        }
                        reply.put("col" + c, out);
                    }
                    default -> {
                        int[] off = new int[n + 1];
                        for (int i = 0; i <= n; i++) {
                            off[i] = offsets.get(s * (stride + 1) + i);
                        }
                        byte[] bytes = new byte[off[n]];
                        for (int i = 0; i < bytes.length; i++) {
                            bytes[i] = chars.get(s * charsStride + i);
                        }
                        reply.put("offsets" + c, off);
                        reply.put("chars" + c, bytes);
                    }
                }
            }
            return reply;
        }
    }

    private static long needed(Throwable failure) {
        for (Throwable t = failure; t != null; t = t.getCause()) {
            java.util.regex.Matcher m = java.util.regex.Pattern.compile("decodes to (\\d+) bytes, beyond").matcher(String.valueOf(t.getMessage()));
            if (m.find()) {
                return Long.parseLong(m.group(1));
            }
        }
        return -1;
    }

    private FileScan() {}
}
