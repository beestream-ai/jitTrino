package ai.beestream.trinojit.engine;

import uk.ac.manchester.tornado.cudf.Cudf;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.List;
import java.util.stream.Stream;

/**
 * Checks the dense path's numeric group keys on a lineitem table: grouping by linenumber (1 to 7)
 * with its true range, with a range too narrow (the dense path must notice and the hashed path
 * answer), and with no range (hashed) gives the same groups, sums, mins and maxes.
 *
 * <p>usage: DenseKeyCheck &lt;lineitem data dir&gt;
 */
public final class DenseKeyCheck {

    private static final int LINENUMBER = 3;
    private static final int QUANTITY = 4;
    private static final int EXTENDEDPRICE = 5;

    public static void main(String[] args) throws IOException {
        List<String> files;
        try (Stream<Path> walk = Files.walk(Path.of(args[0]))) {
            files = walk.filter(p -> p.toString().endsWith(".parquet")).map(Path::toString).sorted().toList();
        }
        long rows = 0;
        for (String f : files) {
            rows += Cudf.parquetMetadata(f)[0];
        }
        List<DeviceTable.Column> columns = List.of(
                new DeviceTable.Column(LINENUMBER, DeviceTable.Kind.INT),
                new DeviceTable.Column(QUANTITY, DeviceTable.Kind.DOUBLE),
                new DeviceTable.Column(EXTENDEDPRICE, DeviceTable.Kind.DOUBLE));
        int[] factors = {1, -2, -2, -2, 2, -2, -2, -2, 2, -2, -2, -2};
        double[] a = {1, 0, 0, 0, 1, 0, 0, 0, 1, 0, 0, 0};
        double[] b = new double[12];
        int[] ops = {Kernels.OP_SUM, Kernels.OP_MIN, Kernels.OP_MAX};
        try (DeviceTable table = new DeviceTable(files, rows, columns, 1 << 20)) {
            String right = show(table.aggregate(new int[0], new double[0], new long[0], new int[] {0}, factors, a, b, ops, new long[] {1},
                    new long[] {7}));
            String narrow = show(table.aggregate(new int[0], new double[0], new long[0], new int[] {0}, factors, a, b, ops, new long[] {1},
                    new long[] {3}));
            String none = show(table.aggregate(new int[0], new double[0], new long[0], new int[] {0}, factors, a, b, ops));
            System.out.println("true range:   " + right);
            System.out.println("narrow range: " + narrow);
            System.out.println("no range:     " + none);
            System.out.println(right.equals(narrow) && right.equals(none) ? "SAME" : "DIFFERENT");
        }
    }

    /** The groups in key order: key, sum(quantity), min(price), max(price), count. */
    private static String show(DeviceTable.Result r) {
        Integer[] order = new Integer[r.groups()];
        for (int i = 0; i < order.length; i++) {
            order[i] = i;
        }
        Arrays.sort(order, (x, y) -> Long.compare(r.keys()[0][x], r.keys()[0][y]));
        StringBuilder out = new StringBuilder();
        for (int g : order) {
            out.append(String.format("[%d %.1f %.2f %.2f %.0f]", r.keys()[0][g], r.sums()[0][g], r.sums()[1][g], r.sums()[2][g], r.sums()[3][g]));
        }
        return out.toString();
    }

    private DenseKeyCheck() {}
}
