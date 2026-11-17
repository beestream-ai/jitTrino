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
 * TPC-H q14 on the device over the Parquet files of a lineitem and a part table (Trino's tpch
 * column names and types): the join, the shipdate filter, the revenue and the PROMO flag on the
 * device, the two sums on the host.
 *
 * <p>usage: JoinBench &lt;lineitem data dir&gt; &lt;part data dir&gt; [repeat]
 */
public final class JoinBench {

    // lineitem
    private static final int L_PARTKEY = 1;
    private static final int L_EXTENDEDPRICE = 5;
    private static final int L_DISCOUNT = 6;
    private static final int L_SHIPDATE = 10;
    // part
    private static final int P_PARTKEY = 0;
    private static final int P_TYPE = 4;

    public static void main(String[] args) throws IOException {
        List<String> lineitem = parquet(args[0]);
        List<String> part = parquet(args[1]);
        int repeat = args.length > 2 ? Integer.parseInt(args[2]) : 5;
        long lRows = rows(lineitem);
        long pRows = rows(part);
        System.out.printf("lineitem %,d rows, part %,d rows%n", lRows, pRows);
        List<DeviceTable.Column> probe = List.of(
                new DeviceTable.Column(L_SHIPDATE, DeviceTable.Kind.INT),
                new DeviceTable.Column(L_PARTKEY, DeviceTable.Kind.LONG),
                new DeviceTable.Column(L_EXTENDEDPRICE, DeviceTable.Kind.DOUBLE),
                new DeviceTable.Column(L_DISCOUNT, DeviceTable.Kind.DOUBLE));
        List<DeviceTable.Column> build = List.of(
                new DeviceTable.Column(P_PARTKEY, DeviceTable.Kind.LONG),
                new DeviceTable.Column(P_TYPE, DeviceTable.Kind.PACKED_STRING));
        long t0 = System.nanoTime();
        try (JoinTable join = new JoinTable(lineitem, lRows, probe, 1, part, pRows, build, 0, 64L << 20, 1 << 22)) {
            System.out.printf("plan %.3f s, duplicate keys %b%n", (System.nanoTime() - t0) / 1e9, join.duplicateKeys());
            System.out.printf("load %.3f s%n", (System.nanoTime() - t0) / 1e9);
            int nP = probe.size();
            int[] preds = {0, Kernels.GE, 0, 0, Kernels.LT, 0};
            double[] from = {LocalDate.of(1995, 9, 1).toEpochDay(), LocalDate.of(1995, 10, 1).toEpochDay()};
            long[] fromBits = {(long) from[0], (long) from[1]};
            // revenue = extendedprice * (1 - discount); promo = type LIKE 'PROMO%'
            int[] outputs = {JoinKernels.OUT_VALUE, 0, 0, JoinKernels.OUT_FLAG, 0, 2, JoinKernels.OUT_LONG, nP, 0};
            int[] factors = {2, 3, -2, -2};
            double[] a = {1, -1, 0, 0};
            double[] b = {0, 1, 0, 0};
            int[] flags = {nP + 1, Kernels.GE | Kernels.UNSIGNED, 0, nP + 1, Kernels.LT | Kernels.UNSIGNED, 0};
            long[] flagBits = {pack("PROMO"), pack("PROMP")};
            for (int r = 0; r < repeat; r++) {
                long t = System.nanoTime();
                JoinTable.Result result = join.join(preds, from, fromBits, new int[0], new double[0], new long[0], outputs, factors, a, b, flags,
                        new double[2], flagBits);
                long device = System.nanoTime() - t;
                double promo = 0;
                double total = 0;
                long promoRows = 0;
                for (int k = 0; k < result.rows(); k++) {
                    double v = result.doubles()[0][k];
                    total += v;
                    if (result.longs()[1][k] == 1) {
                        promo += v;
                        promoRows++;
                    }
                }
                long keys = 0;
                for (long key : result.longs()[2]) {
                    keys += key;
                }
                System.out.printf("run %d: %.4f s device+copy, %,d rows (%,d promo), revenue %.10e, partkey sum %d, q14 %.12f%n", r,
                        device / 1e9, result.rows(), promoRows, total, keys, 100.0 * promo / total);
            }
        }
    }

    static long pack(String s) {
        byte[] bytes = s.getBytes(StandardCharsets.UTF_8);
        long packed = 0;
        for (int i = 0; i < 8; i++) {
            packed = (packed << 8) | (i < bytes.length ? bytes[i] & 0xFFL : 0);
        }
        return packed;
    }

    private static List<String> parquet(String dir) throws IOException {
        try (Stream<Path> walk = Files.walk(Path.of(dir))) {
            return walk.filter(p -> p.toString().endsWith(".parquet")).map(Path::toString).sorted().toList();
        }
    }

    private static long rows(List<String> files) {
        long rows = 0;
        for (String f : files) {
            rows += Cudf.parquetMetadata(f)[0];
        }
        return rows;
    }

    private JoinBench() {}
}
