package ai.beestream.trinojit;

import io.trino.spi.Page;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.block.DictionaryBlock;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.block.VariableWidthBlock;
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.connector.ConnectorPageSource;
import io.trino.spi.connector.SourcePage;
import io.trino.spi.metrics.Metrics;
import io.trino.spi.type.BigintType;
import io.trino.spi.type.DoubleType;
import io.trino.spi.type.Type;
import io.trino.spi.type.VarcharType;

import java.io.IOException;
import java.util.List;
import java.util.OptionalLong;
import java.util.concurrent.CompletableFuture;

import static io.trino.spi.type.DoubleType.DOUBLE;

/**
 * The Iceberg connector's scan, with the predicates this connector took over enforced on its pages
 * and pushed-down expression columns computed: what the plan would have done had this connector not
 * taken them, for queries whose aggregation did not go to the device.
 *
 * <p>Only the predicate columns are read to select rows; the other columns stay lazy until the page
 * is consumed.
 */
final class FilteringPageSource implements ConnectorPageSource {

    private static final int NUMBER = 0;
    private static final int LONG = 1;
    private static final int STRING = 2;

    /** One clause: a column, and its ranges as bounds, one of which ranges must hold. */
    private record Clause(int channel, Type type, int held, JitPredicate[] bounds, int[] rangeStart, int otherChannel) {

        /** Whether a value passes some range: {@code x} as a long (a packed string, unsigned), or {@code d} as a double. */
        boolean passes(long x, double d) {
            for (int r = 0; r < rangeStart.length - 1; r++) {
                boolean ok = true;
                for (int b = rangeStart[r]; b < rangeStart[r + 1] && ok; b++) {
                    ok = held == NUMBER ? JitMetadata.testDouble(d, bounds[b]) : JitMetadata.testLong(x, bounds[b]);
                }
                if (ok) {
                    return true;
                }
            }
            return false;
        }

        /** Whether a string, as its packed first 8 bytes and its length, passes some range. */
        boolean passesString(long packed, int length) {
            for (int r = 0; r < rangeStart.length - 1; r++) {
                boolean ok = true;
                for (int b = rangeStart[r]; b < rangeStart[r + 1] && ok; b++) {
                    ok = JitMetadata.testString(packed, length, bounds[b]);
                }
                if (ok) {
                    return true;
                }
            }
            return false;
        }

        /** Whether the value at the position of a block (not a dictionary or run) passes; a null does not. */
        boolean passes(Block block, int position) {
            if (block.isNull(position)) {
                return false;
            }
            return switch (held) {
                case STRING -> {
                    if (block instanceof VariableWidthBlock v) {
                        io.airlift.slice.Slice raw = v.getRawSlice();
                        int length = v.getSliceLength(position);
                        yield passesString(JitMetadata.pack(raw.byteArray(), raw.byteArrayOffset() + v.getRawSliceOffset(position), Math.min(8, length)), length);
                    }
                    io.airlift.slice.Slice slice = type.getSlice(block, position);
                    yield passesString(JitMetadata.pack(slice.byteArray(), slice.byteArrayOffset(), Math.min(8, slice.length())), slice.length());
                }
                case LONG -> passes(type.getLong(block, position), 0);
                default -> passes(0, type instanceof DoubleType ? DOUBLE.getDouble(block, position) : type.getLong(block, position));
            };
        }

        /** Keeps the selected positions where the comparison of two columns holds. */
        int filterColumns(Block block, Block other, int[] selected, int n) {
            int op = bounds[0].op() & ~JitMetadata.COLUMN;
            int kept = 0;
            for (int i = 0; i < n; i++) {
                int position = selected[i];
                if (block.isNull(position) || other.isNull(position)) {
                    continue;
                }
                boolean ok;
                if (held == NUMBER && type instanceof DoubleType) {
                    double x = DOUBLE.getDouble(block, position);
                    double y = DOUBLE.getDouble(other, position);
                    ok = JitMetadata.testDouble(x, new JitPredicate("", 0, op, y, 0));
                } else {
                    long x = type.getLong(block, position);
                    long y = type.getLong(other, position);
                    ok = JitMetadata.testLong(x, new JitPredicate("", 0, op, 0, y));
                }
                if (ok) {
                    selected[kept++] = position;
                }
            }
            return kept;
        }

        /** Keeps the selected positions that pass; returns how many remain. */
        int filter(Block block, int[] selected, int n) {
            if (block instanceof RunLengthEncodedBlock rle) {
                return passes(rle.getValue(), 0) ? n : 0;
            }
            if (block instanceof DictionaryBlock dictionary) {
                // Each dictionary value once, then the rows by id.
                Block values = dictionary.getDictionary();
                boolean[] pass = new boolean[values.getPositionCount()];
                for (int d = 0; d < pass.length; d++) {
                    pass[d] = passes(values, d);
                }
                int kept = 0;
                for (int i = 0; i < n; i++) {
                    int position = selected[i];
                    if (pass[dictionary.getId(position)]) {
                        selected[kept++] = position;
                    }
                }
                return kept;
            }
            int kept = 0;
            for (int i = 0; i < n; i++) {
                int position = selected[i];
                if (passes(block, position)) {
                    selected[kept++] = position;
                }
            }
            return kept;
        }
    }

    private final ConnectorPageSource delegate;
    private final Clause[] clauses;
    // per output column: channel in the scan, or -1 for an expression
    private final int[] outputChannel;
    // per expression output: per factor, channel (-1 for the constant 1)
    private final int[][] factorChannel;
    private final double[][] factorA;
    private final double[][] factorB;
    private int[] positions = new int[0];

    FilteringPageSource(ConnectorPageSource delegate, JitTableHandle table, List<ColumnHandle> read, List<ColumnHandle> outputs) {
        this.delegate = delegate;
        // The handle's bounds come ordered by group; a clause is one column's.
        List<Clause> list = new java.util.ArrayList<>();
        List<JitPredicate> all = table.predicates();
        for (int p = 0; p < all.size(); ) {
            int clause = all.get(p).clause();
            int q = p;
            List<Integer> starts = new java.util.ArrayList<>();
            int group = Integer.MIN_VALUE;
            while (q < all.size() && all.get(q).clause() == clause) {
                if (all.get(q).group() != group) {
                    group = all.get(q).group();
                    starts.add(q - p);
                }
                q++;
            }
            starts.add(q - p);
            ColumnHandle column = table.sources().get(all.get(p).column());
            Type type = ((io.trino.plugin.iceberg.IcebergColumnHandle) column).getType();
            int held = type instanceof VarcharType ? STRING : type instanceof BigintType ? LONG : NUMBER;
            JitPredicate first = all.get(p);
            int otherChannel = first.isColumnComparison() ? read.indexOf(table.sources().get(first.other())) : -1;
            list.add(new Clause(read.indexOf(column), type, held, all.subList(p, q).toArray(new JitPredicate[0]),
                    starts.stream().mapToInt(Integer::intValue).toArray(), otherChannel));
            p = q;
        }
        clauses = list.toArray(new Clause[0]);
        outputChannel = new int[outputs.size()];
        factorChannel = new int[outputs.size()][];
        factorA = new double[outputs.size()][];
        factorB = new double[outputs.size()][];
        for (int o = 0; o < outputs.size(); o++) {
            ColumnHandle column = outputs.get(o);
            if (column instanceof JitColumnHandle expr) {
                outputChannel[o] = -1;
                List<String> cols = expr.factorColumns();
                factorChannel[o] = new int[cols.size()];
                factorA[o] = new double[cols.size()];
                factorB[o] = new double[cols.size()];
                for (int f = 0; f < cols.size(); f++) {
                    factorChannel[o][f] = cols.get(f) == null ? -1 : read.indexOf(table.sources().get(cols.get(f)));
                    factorA[o][f] = expr.factorA().get(f);
                    factorB[o][f] = expr.factorB().get(f);
                }
            } else {
                outputChannel[o] = read.indexOf(column);
            }
        }
    }

    @Override
    public SourcePage getNextSourcePage() {
        SourcePage page = delegate.getNextSourcePage();
        if (page == null) {
            return null;
        }
        int rows = page.getPositionCount();
        if (positions.length < rows) {
            positions = new int[rows];
        }
        for (int i = 0; i < rows; i++) {
            positions[i] = i;
        }
        // Clause by clause, each over the rows the ones before kept: a later column is decoded
        // only where it still matters.
        int selected = rows;
        for (int c = 0; c < clauses.length && selected > 0; c++) {
            Clause clause = clauses[c];
            selected = clause.otherChannel() >= 0
                    ? clause.filterColumns(page.getBlock(clause.channel()), page.getBlock(clause.otherChannel()), positions, selected)
                    : clause.filter(page.getBlock(clause.channel()), positions, selected);
        }
        if (selected < rows) {
            page.selectPositions(positions, 0, selected);
        }
        Block[] out = new Block[outputChannel.length];
        for (int o = 0; o < out.length; o++) {
            out[o] = outputChannel[o] >= 0 ? page.getBlock(outputChannel[o]) : expression(page, o, selected);
        }
        return SourcePage.create(new Page(selected, out));
    }

    private Block expression(SourcePage page, int output, int rows) {
        int[] channels = factorChannel[output];
        Block[] blocks = new Block[channels.length];
        for (int f = 0; f < channels.length; f++) {
            blocks[f] = channels[f] < 0 ? null : page.getBlock(channels[f]);
        }
        BlockBuilder builder = DOUBLE.createFixedSizeBlockBuilder(rows);
        for (int i = 0; i < rows; i++) {
            double product = 1.0;
            for (int f = 0; f < channels.length; f++) {
                double x = blocks[f] == null ? 1.0 : DOUBLE.getDouble(blocks[f], i);
                product *= factorA[output][f] * x + factorB[output][f];
            }
            DOUBLE.writeDouble(builder, product);
        }
        return builder.build();
    }

    @Override
    public long getCompletedBytes() {
        return delegate.getCompletedBytes();
    }

    @Override
    public OptionalLong getCompletedPositions() {
        return delegate.getCompletedPositions();
    }

    @Override
    public long getReadTimeNanos() {
        return delegate.getReadTimeNanos();
    }

    @Override
    public boolean isFinished() {
        return delegate.isFinished();
    }

    @Override
    public long getMemoryUsage() {
        return delegate.getMemoryUsage();
    }

    @Override
    public CompletableFuture<?> isBlocked() {
        return delegate.isBlocked();
    }

    @Override
    public Metrics getMetrics() {
        return delegate.getMetrics();
    }

    @Override
    public void close() throws IOException {
        delegate.close();
    }
}
