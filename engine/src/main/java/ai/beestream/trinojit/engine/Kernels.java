package ai.beestream.trinojit.engine;

import uk.ac.manchester.tornado.api.KernelContext;
import uk.ac.manchester.tornado.api.types.arrays.ByteArray;
import uk.ac.manchester.tornado.api.types.arrays.DoubleArray;
import uk.ac.manchester.tornado.api.types.arrays.IntArray;
import uk.ac.manchester.tornado.api.types.arrays.LongArray;

/** Device kernels of a filter, projection and grouped aggregation over resident columns. */
final class Kernels {

    static final int GROUP = 256;

    /** Factors per value expression: a value is the product of up to this many {@code a*x+b}. */
    static final int FACTORS = 4;

    /** A filtered-out row's key: the group the host drops. */
    static final long SENTINEL = Long.MIN_VALUE;

    // column kinds
    static final int INT = 0;
    static final int LONG = 1;
    static final int DOUBLE = 2;

    // predicate operators
    static final int EQ = 0;
    static final int NE = 1;
    static final int LT = 2;
    static final int LE = 3;
    static final int GT = 4;
    static final int GE = 5;

    // params
    static final int P_ROWS = 0;
    static final int P_CAP = 1;
    static final int P_PREDS = 2;
    static final int P_KEYS = 3;
    static final int P_VALUES = 4;
    static final int P_SIZE = 5;

    /**
     * Packs each string of a strings column (cuDF layout) into a long that orders as the string
     * does: its first 8 bytes, big-endian, zero-padded. Strings of up to 8 bytes pack exactly.
     */
    static void packStrings(
            KernelContext context,
            IntArray params,
            IntArray offsets,
            ByteArray chars,
            int column,
            int charsStride,
            int slot,
            LongArray longs,
            IntArray tooLong) {
        int i = context.globalIdx;
        int rows = params.get(P_ROWS);
        int cap = params.get(P_CAP);
        if (i < rows) {
            int start = offsets.get(column * (cap + 1) + i);
            int end = offsets.get(column * (cap + 1) + i + 1);
            if (end - start > 8) {
                // Packing would merge strings that differ after their 8th byte: refuse instead.
                tooLong.set(0, 1);
            }
            long packed = 0;
            for (int b = 0; b < 8; b++) {
                packed = packed << 8;
                if (start + b < end) {
                    packed = packed | (chars.get(column * charsStride + start + b) & 0xFFL);
                }
            }
            longs.set(slot * cap + i, packed);
        }
    }

    /**
     * Per row: whether it passes every predicate; its group keys (the sentinel when it does not
     * pass); and each value expression, a product of affine factors of columns.
     *
     * <p>Columns are described by {@code colKind} and {@code colSlot}. Predicates are pairs of
     * (column, operator) in {@code pred} with a constant each in {@code predConst}. A factor's
     * column -1 is the constant 1 (so the factor is {@code a+b}); -2 ends the product.
     */
    static void evaluate(
            KernelContext context,
            IntArray params,
            IntArray colKind,
            IntArray colSlot,
            IntArray pred,
            DoubleArray predConst,
            IntArray keyCol,
            IntArray factorCol,
            DoubleArray factorA,
            DoubleArray factorB,
            IntArray ints,
            LongArray longs,
            DoubleArray doubles,
            LongArray keys,
            DoubleArray values) {
        int i = context.globalIdx;
        int rows = params.get(P_ROWS);
        int cap = params.get(P_CAP);
        if (i < cap) {
            int pass = i < rows ? 1 : 0;
            int preds = params.get(P_PREDS);
            for (int p = 0; p < preds && pass == 1; p++) {
                int c = pred.get(2 * p);
                int op = pred.get(2 * p + 1);
                int kind = colKind.get(c);
                int at = colSlot.get(c) * cap + i;
                double x;
                if (kind == INT) {
                    x = ints.get(at);
                } else if (kind == LONG) {
                    x = longs.get(at);
                } else {
                    x = doubles.get(at);
                }
                double k = predConst.get(p);
                int ok;
                if (op == EQ) {
                    ok = x == k ? 1 : 0;
                } else if (op == NE) {
                    ok = x != k ? 1 : 0;
                } else if (op == LT) {
                    ok = x < k ? 1 : 0;
                } else if (op == LE) {
                    ok = x <= k ? 1 : 0;
                } else if (op == GT) {
                    ok = x > k ? 1 : 0;
                } else {
                    ok = x >= k ? 1 : 0;
                }
                pass = ok;
            }
            int nKeys = params.get(P_KEYS);
            for (int k = 0; k < nKeys; k++) {
                int c = keyCol.get(k);
                long key = 0;
                if (c >= 0) {
                    int at = colSlot.get(c) * cap + i;
                    if (colKind.get(c) == INT) {
                        key = ints.get(at);
                    } else {
                        key = longs.get(at);
                    }
                }
                keys.set(k * cap + i, pass == 1 ? key : SENTINEL);
            }
            int nValues = params.get(P_VALUES);
            for (int v = 0; v < nValues; v++) {
                double product = 1.0;
                for (int f = 0; f < FACTORS; f++) {
                    int c = factorCol.get(v * FACTORS + f);
                    if (c != -2) {
                        double x = 1.0;
                        if (c >= 0) {
                            int kind = colKind.get(c);
                            int at = colSlot.get(c) * cap + i;
                            if (kind == INT) {
                                x = ints.get(at);
                            } else if (kind == LONG) {
                                x = longs.get(at);
                            } else {
                                x = doubles.get(at);
                            }
                        }
                        product = product * (factorA.get(v * FACTORS + f) * x + factorB.get(v * FACTORS + f));
                    }
                }
                values.set(v * cap + i, product);
            }
        }
    }

    /** Copies the first groups' keys and results into the small arrays the host reads. */
    static void collectGroups(
            KernelContext context,
            IntArray params,
            IntArray groups,
            LongArray outKeys,
            DoubleArray outResults,
            int maxGroups,
            LongArray groupKeys,
            DoubleArray groupResults) {
        int g = context.globalIdx;
        int cap = params.get(P_CAP);
        int n = groups.get(0);
        if (g < n && g < maxGroups) {
            int nKeys = params.get(P_KEYS);
            for (int k = 0; k < nKeys; k++) {
                groupKeys.set(k * maxGroups + g, outKeys.get(k * cap + g));
            }
            int nValues = params.get(P_VALUES);
            for (int v = 0; v < nValues; v++) {
                groupResults.set(v * maxGroups + g, outResults.get(v * cap + g));
            }
        }
    }

    private Kernels() {}
}
