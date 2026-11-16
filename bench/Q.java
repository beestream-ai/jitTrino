import java.sql.*;
/** Runs SQL statements against Trino; prints rows (up to 20) and elapsed time per statement. */
public class Q {
    public static void main(String[] a) throws Exception {
        String url = System.getProperty("url", "jdbc:trino://127.0.0.1:8085/iceberg/tpch?user=bench");
        int repeat = Integer.getInteger("repeat", 1);
        try (Connection c = DriverManager.getConnection(url)) {
            for (String sql : a) {
                for (int r = 0; r < repeat; r++) {
                    long t0 = System.nanoTime();
                    int n = 0;
                    StringBuilder out = new StringBuilder();
                    try (Statement s = c.createStatement()) {
                        if (s.execute(sql)) {
                            try (ResultSet rs = s.getResultSet()) {
                                int cols = rs.getMetaData().getColumnCount();
                                while (rs.next()) {
                                    if (n++ < 20) {
                                        for (int i = 1; i <= cols; i++) out.append(i > 1 ? " | " : "").append(rs.getString(i));
                                        out.append('\n');
                                    }
                                }
                            }
                        }
                    }
                    System.out.printf("%.3f s, %d rows: %s%n%s", (System.nanoTime() - t0) / 1e9, n, sql.length() > 70 ? sql.substring(0, 70) + "..." : sql, r == repeat - 1 ? out : "");
                }
            }
        }
    }
}
