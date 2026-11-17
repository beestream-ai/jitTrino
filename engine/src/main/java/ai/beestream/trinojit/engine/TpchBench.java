package ai.beestream.trinojit.engine;

import uk.ac.manchester.tornado.cudf.Cudf;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.LocalDate;
import java.util.List;
import java.util.stream.Stream;

/**
 * TPC-H q1 and q6 over the Parquet files of a lineitem table (Trino's tpch column names and types),
 * on the device: the first run reads the files, later runs use the resident columns.
 *
 * <pre>TpchBench &lt;table data dir&gt; [repeat]</pre>
 */
public final class TpchBench {

    // engine column ids
    static final int QTY = 0;
    static final int PRICE = 1;
    static final int DISC = 2;
    static final int TAX = 3;
    static final int SHIPDATE = 4;
    static final int RETURNFLAG = 5;
    static final int LINESTATUS = 6;
    static final int NONE = -2;
    static final int ONE = -1;

    public static void main(String[] args) throws IOException {
        List<String> files;
        try (Stream<Path> walk = Files.walk(Path.of(args[0]))) {
            files = walk.filter(p -> p.toString().endsWith(".parquet")).map(Path::toString).sorted().toList();
        }
        int repeat = args.length > 1 ? Integer.parseInt(args[1]) : 5;
        long rows = 0;
        for (String f : files) {
            rows += Cudf.parquetMetadata(f)[0];
        }
        System.out.printf("%d files, %,d rows%n", files.size(), rows);
        List<DeviceTable.Column> columns =
                List.of(
                        new DeviceTable.Column(4, DeviceTable.Kind.DOUBLE),
                        new DeviceTable.Column(5, DeviceTable.Kind.DOUBLE),
                        new DeviceTable.Column(6, DeviceTable.Kind.DOUBLE),
                        new DeviceTable.Column(7, DeviceTable.Kind.DOUBLE),
                        new DeviceTable.Column(10, DeviceTable.Kind.INT),
                        new DeviceTable.Column(8, DeviceTable.Kind.PACKED_STRING),
                        new DeviceTable.Column(9, DeviceTable.Kind.PACKED_STRING));
        long t0 = System.nanoTime();
        try (DeviceTable table = new DeviceTable(files, rows, columns, rows + 1024)) {
            System.out.printf("plan built in %.3f s%n", (System.nanoTime() - t0) / 1e9);
            for (int r = 0; r < repeat; r++) {
                long q = System.nanoTime();
                DeviceTable.Result q1 = q1(table);
                long q1Nanos = System.nanoTime() - q;
                q = System.nanoTime();
                DeviceTable.Result q6 = q6(table);
                long q6Nanos = System.nanoTime() - q;
                System.out.printf("run %d: q1 %.4f s, q6 %.4f s%n", r, q1Nanos / 1e9, q6Nanos / 1e9);
                if (r == repeat - 1) {
                    printQ1(q1);
                    System.out.println("q6 revenue " + q6.sums()[0][0]);
                }
            }
        }
    }

    static DeviceTable.Result q1(DeviceTable table) {
        double cutoff = LocalDate.of(1998, 12, 1).minusDays(90).toEpochDay();
        int[] factors = {
            QTY, NONE, NONE, NONE,
            PRICE, NONE, NONE, NONE,
            PRICE, DISC, NONE, NONE,
            PRICE, DISC, TAX, NONE,
            DISC, NONE, NONE, NONE,
            ONE, NONE, NONE, NONE
        };
        double[] a = {
            1, 0, 0, 0,
            1, 0, 0, 0,
            1, -1, 0, 0,
            1, -1, 1, 0,
            1, 0, 0, 0,
            0, 0, 0, 0
        };
        double[] b = {
            0, 0, 0, 0,
            0, 0, 0, 0,
            0, 1, 0, 0,
            0, 1, 1, 0,
            0, 0, 0, 0,
            1, 0, 0, 0
        };
        return table.aggregate(
                new int[] {SHIPDATE, Kernels.LE, 0}, new double[] {cutoff}, new long[] {(long) cutoff},
                new int[] {RETURNFLAG, LINESTATUS}, factors, a, b);
    }

    static DeviceTable.Result q6(DeviceTable table) {
        int[] preds = {
            SHIPDATE, Kernels.GE, 0,
            SHIPDATE, Kernels.LT, 0,
            DISC, Kernels.GE, 0,
            DISC, Kernels.LE, 0,
            QTY, Kernels.LT, 0
        };
        double[] constants = {
            LocalDate.of(1994, 1, 1).toEpochDay(),
            LocalDate.of(1995, 1, 1).toEpochDay(),
            0.05, // 0.06 - 0.01 in Trino is DECIMAL arithmetic: exactly 0.05
            0.07,
            24
        };
        return table.aggregate(
                preds, constants, new long[constants.length], new int[] {ONE},
                new int[] {PRICE, DISC, NONE, NONE}, new double[] {1, 1, 0, 0}, new double[] {0, 0, 0, 0});
    }

    static void printQ1(DeviceTable.Result r) {
        Integer[] order = new Integer[r.groups()];
        for (int i = 0; i < order.length; i++) {
            order[i] = i;
        }
        java.util.Arrays.sort(order, (x, y) -> {
            int c = Long.compare(r.keys()[0][x], r.keys()[0][y]);
            return c != 0 ? c : Long.compare(r.keys()[1][x], r.keys()[1][y]);
        });
        for (int g : order) {
            double count = r.sums()[5][g];
            System.out.printf(
                    "%s | %s | %s | %s | %s | %s | %s | %s | %s | %d%n",
                    unpack(r.keys()[0][g]), unpack(r.keys()[1][g]),
                    r.sums()[0][g], r.sums()[1][g], r.sums()[2][g], r.sums()[3][g],
                    r.sums()[0][g] / count, r.sums()[1][g] / count, r.sums()[4][g] / count, (long) count);
        }
    }

    static String unpack(long packed) {
        byte[] bytes = new byte[8];
        int n = 0;
        for (int i = 7; i >= 0; i--) {
            byte b = (byte) (packed >>> (8 * i));
            if (b == 0) {
                break;
            }
            bytes[n++] = b;
        }
        return new String(bytes, 0, n, StandardCharsets.UTF_8);
    }

    private TpchBench() {}
}
