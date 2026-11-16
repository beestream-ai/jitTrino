package ai.beestream.trinojit;

import io.airlift.slice.Slices;
import io.trino.spi.Page;
import io.trino.spi.TrinoException;
import io.trino.spi.block.Block;
import io.trino.spi.block.IntArrayBlock;
import io.trino.spi.block.LongArrayBlock;
import io.trino.spi.block.VariableWidthBlock;
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.connector.ConnectorPageSource;
import io.trino.spi.connector.SourcePage;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static io.trino.spi.StandardErrorCode.NOT_SUPPORTED;

/**
 * One data file's rows: the device decodes the columns the query reads and those its pushed-down
 * predicates test; the predicates are applied here.
 */
final class JitScanPageSource implements ConnectorPageSource {

    private static final int SCAN_STRING = 3;

    private final Page page;
    private final long readNanos;
    private final long bytes;
    private boolean finished;

    JitScanPageSource(JitTableHandle table, IcebergTables.Snapshot snapshot, String file, List<ColumnHandle> requested) {
        long t0 = System.nanoTime();
        // Requested columns first, then any column only a predicate reads.
        Map<String, JitColumnHandle> byName = new HashMap<>();
        for (JitColumnHandle c : snapshot.columns()) {
            byName.put(c.name(), c);
        }
        Map<String, JitColumnHandle> read = new LinkedHashMap<>();
        for (ColumnHandle h : requested) {
            JitColumnHandle c = (JitColumnHandle) h;
            if (c.expression().isPresent()) {
                // A projection pushed down without its aggregation: computed here from its columns.
                for (String f : c.factorColumns()) {
                    if (f != null) {
                        read.putIfAbsent(f, byName.get(f));
                    }
                }
                continue;
            }
            if (!c.fromTable() || c.kind() < 0) {
                throw new TrinoException(NOT_SUPPORTED, "The jit catalog cannot read column " + c.name() + " of type " + c.type());
            }
            read.putIfAbsent(c.name(), c);
        }
        for (JitPredicate p : table.predicates()) {
            read.putIfAbsent(p.column(), byName.get(p.column()));
        }
        List<String> names = new ArrayList<>(read.keySet());
        List<int[]> columns = new ArrayList<>();
        for (JitColumnHandle c : read.values()) {
            columns.add(new int[] {c.fileIndex(), c.kind() == Handles.PACKED_STRING ? SCAN_STRING : c.kind()});
        }
        Map<String, Object> request = new HashMap<>();
        request.put("op", "scan");
        request.put("file", file);
        request.put("columns", columns);
        request.put("chars", 1L << 20);
        Map<String, Object> reply = EngineBridge.engine().apply(request);
        int n = (int) (long) (Long) reply.get("rows");

        Block[] blocks = new Block[names.size()];
        long size = 0;
        for (int c = 0; c < names.size(); c++) {
            JitColumnHandle column = read.get(names.get(c));
            byte[] valid = (byte[]) reply.get("valid" + c);
            Optional<long[]> nulls = nulls(valid, n);
            Object data = reply.get("col" + c);
            if (column.kind() == Handles.PACKED_STRING) {
                int[] offsets = (int[]) reply.get("offsets" + c);
                byte[] chars = (byte[]) reply.get("chars" + c);
                blocks[c] = new VariableWidthBlock(n, Slices.wrappedBuffer(chars), offsets, nulls);
                size += chars.length + 4L * n;
            } else if (data instanceof int[] ints) {
                blocks[c] = new IntArrayBlock(n, nulls, ints);
                size += 4L * n;
            } else if (data instanceof long[] longs) {
                blocks[c] = new LongArrayBlock(n, nulls, longs);
                size += 8L * n;
            } else {
                double[] doubles = (double[]) data;
                long[] bits = new long[n];
                for (int i = 0; i < n; i++) {
                    bits[i] = Double.doubleToLongBits(doubles[i]);
                }
                blocks[c] = new LongArrayBlock(n, nulls, bits);
                size += 8L * n;
            }
        }

        // The pushed-down predicates: a null never passes.
        int[] selected = new int[n];
        int count = 0;
        for (int i = 0; i < n; i++) {
            boolean pass = true;
            for (JitPredicate p : table.predicates()) {
                int c = names.indexOf(p.column());
                if (((byte[]) reply.get("valid" + c))[i] == 0) {
                    pass = false;
                    break;
                }
                Object data = reply.get("col" + c);
                double x = data instanceof int[] ints ? ints[i] : data instanceof long[] longs ? longs[i] : ((double[]) data)[i];
                double k = p.constant();
                pass = switch (p.op()) {
                    case JitMetadata.EQ -> x == k;
                    case JitMetadata.LT -> x < k;
                    case JitMetadata.LE -> x <= k;
                    case JitMetadata.GT -> x > k;
                    case JitMetadata.GE -> x >= k;
                    default -> x != k;
                };
                if (!pass) {
                    break;
                }
            }
            if (pass) {
                selected[count++] = i;
            }
        }
        Block[] out = new Block[requested.size()];
        for (int c = 0; c < requested.size(); c++) {
            JitColumnHandle column = (JitColumnHandle) requested.get(c);
            if (column.expression().isEmpty()) {
                out[c] = blocks[names.indexOf(column.name())];
                continue;
            }
            long[] bits = new long[n];
            for (int i = 0; i < n; i++) {
                double product = 1.0;
                for (int f = 0; f < column.factorColumns().size(); f++) {
                    String col = column.factorColumns().get(f);
                    double x = col == null ? 1.0 : ((double[]) reply.get("col" + names.indexOf(col)))[i];
                    product *= column.factorA().get(f) * x + column.factorB().get(f);
                }
                bits[i] = Double.doubleToLongBits(product);
            }
            out[c] = new LongArrayBlock(n, Optional.empty(), bits);
        }
        Page full = new Page(n, out);
        this.page = count == n ? full : full.getPositions(selected, 0, count);
        this.bytes = size;
        this.readNanos = System.nanoTime() - t0;
    }

    private static Optional<long[]> nulls(byte[] valid, int n) {
        long[] bits = null;
        for (int i = 0; i < n; i++) {
            if (valid[i] == 0) {
                if (bits == null) {
                    bits = new long[(n + 63) / 64];
                }
                bits[i >>> 6] |= 1L << (i & 63);
            }
        }
        return Optional.ofNullable(bits);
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
        return bytes;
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
