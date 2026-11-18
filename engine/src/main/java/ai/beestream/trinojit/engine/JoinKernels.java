package ai.beestream.trinojit.engine;

import uk.ac.manchester.tornado.api.KernelContext;
import uk.ac.manchester.tornado.api.types.arrays.ByteArray;
import uk.ac.manchester.tornado.api.types.arrays.DoubleArray;
import uk.ac.manchester.tornado.api.types.arrays.IntArray;
import uk.ac.manchester.tornado.api.types.arrays.LongArray;

/**
 * Device kernels of an inner equi-join of a probe table with a build table whose keys are unique.
 *
 * <p>The split is flink-jitsql's: cuDF orders the build keys once, when the tables load; a kernel
 * filters each probe row and binary-searches its key among them; cuDF compacts the matches; a
 * kernel computes the output columns of each matched pair. Columns are numbered probe first, then
 * build: column {@code c} at or past the probe's column count is the build's {@code c - count}.
 */
final class JoinKernels {

    // modes
    static final int LOAD = 1;
    static final int QUERY = 2;

    // outputs: (kind, a, b) each
    /** A value expression, {@code a} its index among the factor groups: a double. */
    static final int OUT_VALUE = 0;
    /** One clause over a column, the bounds {@code [a, b)} of the flag bounds: 1 or 0, a long. */
    static final int OUT_FLAG = 1;
    /** Column {@code a}, held as an int or a long (a packed string): a long. */
    static final int OUT_LONG = 2;
    /** Column {@code a}, held as a double: a double. */
    static final int OUT_DOUBLE = 3;
    /** The pair's build row, its position in the build table's files: a long. */
    static final int OUT_ROW = 4;

    // params
    static final int J_MODE = 0;
    static final int J_PROBE_ROWS = 1;
    static final int J_PROBE_CAP = 2;
    static final int J_BUILD_ROWS = 3;
    static final int J_BUILD_CAP = 4;
    static final int J_PROBE_KEY = 5;
    static final int J_BUILD_KEY = 6;
    static final int J_PROBE_PREDS = 7;
    static final int J_BUILD_PREDS = 8;
    static final int J_OUTPUTS = 9;
    static final int J_OUT_CAP = 10;
    static final int J_PROBE_COLUMNS = 11;
    /** 1 when the build comes from the host with each query: its keys are ordered per query. */
    static final int J_BUILD_EACH = 12;
    static final int J_SIZE = 13;

    /** Whether the build's keys are ordered in this execution: at the load, or per query for a build from the host. */
    static boolean buildsNow(IntArray jp) {
        int mode = jp.get(J_MODE);
        return mode == LOAD || (mode == QUERY && jp.get(J_BUILD_EACH) == 1);
    }

    /** Column {@code c} of a side at row {@code i}, an int or a long, as a long. */
    static long key(int c, int i, int cap, IntArray kind, IntArray slot, IntArray ints, LongArray longs) {
        int at = slot.get(c) * cap + i;
        long k;
        if (kind.get(c) == Kernels.INT) {
            k = ints.get(at);
        } else {
            k = longs.get(at);
        }
        return k;
    }

    /** On the load: the build's keys, as longs. */
    static void buildKeys(KernelContext context, IntArray jp, IntArray bKind, IntArray bSlot, IntArray bInts, LongArray bLongs, LongArray bKey) {
        int i = context.globalIdx;
        if (buildsNow(jp) && i < jp.get(J_BUILD_ROWS)) {
            bKey.set(i, key(jp.get(J_BUILD_KEY), i, jp.get(J_BUILD_CAP), bKind, bSlot, bInts, bLongs));
        }
    }

    /** On the load, after cuDF ordered them: the build's keys in order, and whether two are equal. */
    static void gatherKeys(KernelContext context, IntArray jp, LongArray bKey, IntArray order, LongArray sorted, IntArray dup) {
        int j = context.globalIdx;
        if (buildsNow(jp) && j < jp.get(J_BUILD_ROWS)) {
            long k = bKey.get(order.get(j));
            sorted.set(j, k);
            if (j > 0 && bKey.get(order.get(j - 1)) == k) {
                dup.set(0, 1);
            }
        }
    }

    /**
     * Per probe row: whether it passes the probe's predicates, has a build row with its key, and
     * that row passes the build's predicates; the build row in {@code match}.
     */
    static void probe(KernelContext context, IntArray jp, IntArray pKind, IntArray pSlot, IntArray pInts, LongArray pLongs, DoubleArray pDoubles,
            IntArray pPred, DoubleArray pConst, LongArray pBits, IntArray bKind, IntArray bSlot, IntArray bInts, LongArray bLongs,
            DoubleArray bDoubles, IntArray bPred, DoubleArray bConst, LongArray bBits, LongArray sorted, IntArray order, ByteArray mask,
            IntArray match, ByteArray pLengths, ByteArray bLengths) {
        int i = context.globalIdx;
        int rows = jp.get(J_PROBE_ROWS);
        if (i < rows) {
            int m = 0;
            if (jp.get(J_MODE) == QUERY) {
                int pCap = jp.get(J_PROBE_CAP);
                if (Kernels.passes(i, pCap, jp.get(J_PROBE_PREDS), pKind, pSlot, pLengths, pPred, pConst, pBits, pInts, pLongs, pDoubles) == 1) {
                    long k = key(jp.get(J_PROBE_KEY), i, pCap, pKind, pSlot, pInts, pLongs);
                    int n = jp.get(J_BUILD_ROWS);
                    int lo = 0;
                    int hi = n;
                    for (int it = 0; it < 64 && lo < hi; it++) {
                        int mid = (lo + hi) >>> 1;
                        if (sorted.get(mid) < k) {
                            lo = mid + 1;
                        } else {
                            hi = mid;
                        }
                    }
                    if (lo < n && sorted.get(lo) == k) {
                        int d = order.get(lo);
                        if (Kernels.passes(d, jp.get(J_BUILD_CAP), jp.get(J_BUILD_PREDS), bKind, bSlot, bLengths, bPred, bConst, bBits, bInts, bLongs,
                                bDoubles) == 1) {
                            m = 1;
                            match.set(i, d);
                        }
                    }
                }
            }
            mask.set(i, (byte) m);
        }
    }

    /** Column {@code c} of the pair (probe row {@code i}, build row {@code d}) as a double. */
    static double pairValue(int c, int i, int d, IntArray jp, IntArray pKind, IntArray pSlot, IntArray pInts, LongArray pLongs,
            DoubleArray pDoubles, IntArray bKind, IntArray bSlot, IntArray bInts, LongArray bLongs, DoubleArray bDoubles) {
        int nP = jp.get(J_PROBE_COLUMNS);
        double x;
        if (c < nP) {
            x = Kernels.column(c, i, jp.get(J_PROBE_CAP), pKind, pSlot, pInts, pLongs, pDoubles);
        } else {
            x = Kernels.column(c - nP, d, jp.get(J_BUILD_CAP), bKind, bSlot, bInts, bLongs, bDoubles);
        }
        return x;
    }

    /** Column {@code c} of the pair, held as an int or a long, as a long. */
    static long pairLong(int c, int i, int d, IntArray jp, IntArray pKind, IntArray pSlot, IntArray pInts, LongArray pLongs, IntArray bKind,
            IntArray bSlot, IntArray bInts, LongArray bLongs) {
        int nP = jp.get(J_PROBE_COLUMNS);
        long x;
        if (c < nP) {
            x = key(c, i, jp.get(J_PROBE_CAP), pKind, pSlot, pInts, pLongs);
        } else {
            x = key(c - nP, d, jp.get(J_BUILD_CAP), bKind, bSlot, bInts, bLongs);
        }
        return x;
    }

    /** Whether the pair passes flag bound {@code p}, compared as {@link Kernels#bound} compares. */
    static int flagBound(int p, int i, int d, IntArray jp, IntArray pKind, IntArray pSlot, IntArray pInts, LongArray pLongs,
            DoubleArray pDoubles, IntArray bKind, IntArray bSlot, IntArray bInts, LongArray bLongs, DoubleArray bDoubles, IntArray fPred,
            DoubleArray fConst, LongArray fBits, ByteArray pLengths, ByteArray bLengths) {
        int c = fPred.get(3 * p);
        int op = fPred.get(3 * p + 1);
        int nP = jp.get(J_PROBE_COLUMNS);
        int kind;
        if (c < nP) {
            kind = pKind.get(c);
        } else {
            kind = bKind.get(c - nP);
        }
        int cmp;
        if (kind == Kernels.LONG) {
            long x = pairLong(c, i, d, jp, pKind, pSlot, pInts, pLongs, bKind, bSlot, bInts, bLongs);
            long k = fBits.get(p);
            int string = 0;
            if (op >= Kernels.UNSIGNED) {
                x = x ^ Long.MIN_VALUE;
                k = k ^ Long.MIN_VALUE;
                op = op - Kernels.UNSIGNED;
                string = 1;
            }
            cmp = x < k ? -1 : (x > k ? 1 : 0);
            if (string == 1 && cmp == 0) {
                int length;
                if (c < nP) {
                    length = pLengths.get(pSlot.get(c) * jp.get(J_PROBE_CAP) + i) & 0xFF;
                } else {
                    length = bLengths.get(bSlot.get(c - nP) * jp.get(J_BUILD_CAP) + d) & 0xFF;
                }
                if (length > fConst.get(p)) {
                    cmp = 1;
                }
            }
        } else {
            double x = pairValue(c, i, d, jp, pKind, pSlot, pInts, pLongs, pDoubles, bKind, bSlot, bInts, bLongs, bDoubles);
            double k = fConst.get(p);
            cmp = x < k ? -1 : (x > k ? 1 : (x == k ? 0 : 2));
        }
        int ok = 0;
        if (cmp != 2) {
            ok = Kernels.satisfies(cmp, op);
        }
        return ok;
    }

    /** Per matched pair {@code k}: each output, output-major at {@code o * outCap + k}. */
    static void emit(KernelContext context, IntArray jp, IntArray pKind, IntArray pSlot, IntArray pInts, LongArray pLongs, DoubleArray pDoubles,
            IntArray bKind, IntArray bSlot, IntArray bInts, LongArray bLongs, DoubleArray bDoubles, IntArray sel, IntArray match, IntArray count,
            IntArray outSpec, IntArray factorCol, DoubleArray factorA, DoubleArray factorB, IntArray fPred, DoubleArray fConst, LongArray fBits,
            DoubleArray outD, LongArray outL, ByteArray pLengths, ByteArray bLengths) {
        int k = context.globalIdx;
        int outCap = jp.get(J_OUT_CAP);
        if (jp.get(J_MODE) == QUERY && k < count.get(0) && k < outCap) {
            int i = sel.get(k);
            int d = match.get(i);
            int nOut = jp.get(J_OUTPUTS);
            for (int o = 0; o < nOut; o++) {
                int kind = outSpec.get(3 * o);
                int a = outSpec.get(3 * o + 1);
                int b = outSpec.get(3 * o + 2);
                int at = o * outCap + k;
                if (kind == OUT_VALUE) {
                    double product = 1.0;
                    for (int f = 0; f < Kernels.FACTORS; f++) {
                        int c = factorCol.get(a * Kernels.FACTORS + f);
                        if (c != -2) {
                            double x = 1.0;
                            if (c >= 0) {
                                x = pairValue(c, i, d, jp, pKind, pSlot, pInts, pLongs, pDoubles, bKind, bSlot, bInts, bLongs, bDoubles);
                            }
                            product = product * (factorA.get(a * Kernels.FACTORS + f) * x + factorB.get(a * Kernels.FACTORS + f));
                        }
                    }
                    outD.set(at, product);
                } else if (kind == OUT_FLAG) {
                    // One clause: some range, a group of bounds, with all its bounds.
                    int clauseOk = 0;
                    int group = -1;
                    int rangeOk = 0;
                    for (int p = a; p < b && clauseOk == 0; p++) {
                        int g = fPred.get(3 * p + 2);
                        if (g != group) {
                            if (group >= 0 && rangeOk == 1) {
                                clauseOk = 1;
                            }
                            group = g;
                            rangeOk = 1;
                        }
                        if (clauseOk == 0 && rangeOk == 1) {
                            rangeOk = flagBound(p, i, d, jp, pKind, pSlot, pInts, pLongs, pDoubles, bKind, bSlot, bInts, bLongs, bDoubles, fPred,
                                    fConst, fBits, pLengths, bLengths);
                        }
                    }
                    if (group >= 0 && rangeOk == 1) {
                        clauseOk = 1;
                    }
                    outL.set(at, clauseOk);
                } else if (kind == OUT_ROW) {
                    outL.set(at, d);
                } else if (kind == OUT_LONG) {
                    outL.set(at, pairLong(a, i, d, jp, pKind, pSlot, pInts, pLongs, bKind, bSlot, bInts, bLongs));
                } else {
                    outD.set(at, pairValue(a, i, d, jp, pKind, pSlot, pInts, pLongs, pDoubles, bKind, bSlot, bInts, bLongs, bDoubles));
                }
            }
        }
    }

    private JoinKernels() {}
}
