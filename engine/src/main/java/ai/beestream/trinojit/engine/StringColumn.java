package ai.beestream.trinojit.engine;

import uk.ac.manchester.tornado.api.TaskGraph;
import uk.ac.manchester.tornado.api.TornadoExecutionPlan;
import uk.ac.manchester.tornado.api.enums.DataTransferMode;
import uk.ac.manchester.tornado.api.types.arrays.ByteArray;
import uk.ac.manchester.tornado.api.types.arrays.IntArray;
import uk.ac.manchester.tornado.cudf.Cudf;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

/** One string column of a set of Parquet files, decoded by cuDF and copied to the host whole. */
final class StringColumn {

    static Map<String, Object> read(List<String> files, long rows, int column, long chars) {
        if (rows > Integer.MAX_VALUE - 1 || chars > Integer.MAX_VALUE - 8) {
            throw new UnsupportedOperationException("A string column of " + rows + " rows and " + chars + " bytes");
        }
        int cap = (int) rows;
        StringBuilder path = new StringBuilder(String.join("\n", files));
        long[] rowsHolder = {rows};
        IntArray offsets = new IntArray(cap + 1);
        ByteArray bytes = new ByteArray(Math.max(1024, chars));
        ByteArray valid = new ByteArray(Math.max(1, cap));
        TaskGraph graph = new TaskGraph("strings")
                .transferToDevice(DataTransferMode.FIRST_EXECUTION, offsets, bytes, valid)
                .libraryTask("read", Cudf::readParquetStringColumns, path, new int[] {column}, rowsHolder, cap, offsets, bytes,
                        Math.max(1024, chars), valid, 0)
                .transferToHost(DataTransferMode.EVERY_EXECUTION, offsets, bytes);
        try (TornadoExecutionPlan plan = new TornadoExecutionPlan(graph.snapshot())) {
            plan.execute();
            int[] o = new int[cap + 1];
            for (int i = 0; i <= cap; i++) {
                o[i] = offsets.get(i);
            }
            byte[] b = new byte[o[cap]];
            for (int i = 0; i < b.length; i++) {
                b[i] = bytes.get(i);
            }
            plan.freeDeviceMemory();
            Map<String, Object> reply = new HashMap<>();
            reply.put("offsets", o);
            reply.put("bytes", b);
            return reply;
        } catch (RuntimeException e) {
            throw e;
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }

    private StringColumn() {}
}
