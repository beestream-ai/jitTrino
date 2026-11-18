package ai.beestream.trinojit.engine;

import uk.ac.manchester.tornado.api.KernelContext;
import uk.ac.manchester.tornado.api.types.arrays.ByteArray;
import uk.ac.manchester.tornado.api.types.arrays.DoubleArray;
import uk.ac.manchester.tornado.api.types.arrays.IntArray;
import uk.ac.manchester.tornado.api.types.arrays.LongArray;

/**
 * Device kernels of a filter, projection and grouped aggregation over resident columns.
 *
 * <p>Two aggregation paths. Dense: when every group key is a string column with a small
 * dictionary, a row's group is a number below {@link #SLOTS} / values, and one kernel filters,
 * evaluates and sums into per-thread accumulators in local memory, with no intermediate column.
 * Hashed: otherwise, a chunk of rows gets keys and values written out and cuDF groups them.
 */
final class Kernels {

    static final int GROUP = 256;

    /** Factors per value expression: a value is the product of up to this many {@code a*x+b}. */
    static final int FACTORS = 4;

    /** A filtered-out row's key on the hashed path: the group the host drops. */
    static final long SENTINEL = Long.MIN_VALUE;

    /** Distinct values a string column may have for the dense path. */
    static final int DICT = 64;

    /** Accumulators a thread keeps on the dense path: groups times values. */
    static final int SLOTS = 64;

    /** Threads a block on the dense path; their accumulators fill the block's local memory. */
    static final int DENSE_THREADS = 64;

    /** Blocks on the dense path. */
    static final int DENSE_BLOCKS = 1024;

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
    /** Set in an operator: the column is a packed string, compared unsigned. */
    static final int UNSIGNED = 8;
    /** Set in an operator: the bound is another column of the row, its index in the bound's bits. */
    static final int COLUMN = 16;

    // aggregations of a value
    static final int OP_SUM = 0;
    static final int OP_MIN = 1;
    static final int OP_MAX = 2;

    /** An aggregation's empty value: 0 for a sum, the largest double for a min, the smallest for a max. */
    static double initial(int op) {
        double x = 0.0;
        if (op == OP_MIN) {
            x = Double.MAX_VALUE;
        } else if (op == OP_MAX) {
            x = -Double.MAX_VALUE;
        }
        return x;
    }

    /** Two partial aggregates of one value combined. */
    static double combine(int op, double a, double b) {
        double r;
        if (op == OP_MIN) {
            r = a < b ? a : b;
        } else if (op == OP_MAX) {
            r = a > b ? a : b;
        } else {
            r = a + b;
        }
        return r;
    }

    // modes
    static final int DENSE = 1;
    static final int HASHED = 2;

    // params
    static final int P_ROWS = 0;
    static final int P_CAP = 1;
    static final int P_PREDS = 2;
    static final int P_KEYS = 3;
    static final int P_VALUES = 4;
    static final int P_MODE = 5;
    static final int P_LOAD = 6;
    static final int P_ENCODE = 7;
    static final int P_OFFSET = 8;
    static final int P_CHUNK_ROWS = 9;
    static final int P_CHUNK = 10;
    static final int P_STRINGS = 11;
    static final int P_FIRST_STRING = 12;
    static final int P_SIZE = 13;

    /** The value of column {@code c} at row {@code i}, as a double. */
    static double column(int c, int i, int cap, IntArray colKind, IntArray colSlot, IntArray ints, LongArray longs, DoubleArray doubles) {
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
        return x;
    }

    /** Whether {@code c} (negative, zero or positive, as {@code x} compares with the bound) satisfies {@code op}. */
    static int satisfies(int c, int op) {
        int ok;
        if (op == EQ) {
            ok = c == 0 ? 1 : 0;
        } else if (op == NE) {
            ok = c != 0 ? 1 : 0;
        } else if (op == LT) {
            ok = c < 0 ? 1 : 0;
        } else if (op == LE) {
            ok = c <= 0 ? 1 : 0;
        } else if (op == GT) {
            ok = c > 0 ? 1 : 0;
        } else {
            ok = c >= 0 ? 1 : 0;
        }
        return ok;
    }

    /** Whether row {@code i} passes bound {@code p}: as a long for a column held as one, else as a double. */
    static int bound(int p, int i, int cap, IntArray colKind, IntArray colSlot, ByteArray lengths, IntArray pred, DoubleArray predConst, LongArray predBits,
            IntArray ints, LongArray longs, DoubleArray doubles) {
        int c = pred.get(3 * p);
        int op = pred.get(3 * p + 1);
        int cmp;
        if (op >= COLUMN) {
            // Two columns of the row, of one type: longs as longs, the rest as doubles.
            int other = (int) predBits.get(p);
            op = op - COLUMN;
            if (colKind.get(c) == LONG) {
                long x = longs.get(colSlot.get(c) * cap + i);
                long y = longs.get(colSlot.get(other) * cap + i);
                cmp = x < y ? -1 : (x > y ? 1 : 0);
            } else {
                double x = column(c, i, cap, colKind, colSlot, ints, longs, doubles);
                double y = column(other, i, cap, colKind, colSlot, ints, longs, doubles);
                cmp = x < y ? -1 : (x > y ? 1 : (x == y ? 0 : 2));
            }
        } else if (colKind.get(c) == LONG) {
            long x = longs.get(colSlot.get(c) * cap + i);
            long k = predBits.get(p);
            int string = 0;
            if (op >= UNSIGNED) {
                // Unsigned order: flip the sign bits.
                x = x ^ Long.MIN_VALUE;
                k = k ^ Long.MIN_VALUE;
                op = op - UNSIGNED;
                string = 1;
            }
            cmp = x < k ? -1 : (x > k ? 1 : 0);
            if (string == 1 && cmp == 0) {
                // Equal first 8 bytes: the longer string is the greater (the bound's length is its constant).
                int length = lengths.get(colSlot.get(c) * cap + i) & 0xFF;
                if (length > predConst.get(p)) {
                    cmp = 1;
                }
            }
        } else {
            double x = column(c, i, cap, colKind, colSlot, ints, longs, doubles);
            double k = predConst.get(p);
            cmp = x < k ? -1 : (x > k ? 1 : (x == k ? 0 : 2));
        }
        return cmp == 2 ? 0 : satisfies(cmp, op);
    }

    /**
     * Whether row {@code i} passes every clause: some range of each with all its bounds. Bounds come
     * ordered by group; a group's bounds are a range, a clause's ranges ({@code group >> 16}) its
     * alternatives.
     */
    static int passes(int i, int cap, int preds, IntArray colKind, IntArray colSlot, ByteArray lengths, IntArray pred, DoubleArray predConst,
            LongArray predBits, IntArray ints, LongArray longs, DoubleArray doubles) {
        int pass = 1;
        int clause = -1;
        int clauseOk = 0;
        int group = -1;
        int rangeOk = 0;
        for (int p = 0; p < preds && pass == 1; p++) {
            int g = pred.get(3 * p + 2);
            if (g != group) {
                if (group >= 0 && rangeOk == 1) {
                    clauseOk = 1;
                }
                int cl = g >> 16;
                if (cl != clause) {
                    if (clause >= 0 && clauseOk == 0) {
                        pass = 0;
                    }
                    clause = cl;
                    clauseOk = 0;
                }
                group = g;
                rangeOk = 1;
            }
            if (rangeOk == 1 && clauseOk == 0) {
                rangeOk = bound(p, i, cap, colKind, colSlot, lengths, pred, predConst, predBits, ints, longs, doubles);
            }
        }
        if (pass == 1 && group >= 0) {
            if (rangeOk == 1) {
                clauseOk = 1;
            }
            if (clauseOk == 0) {
                pass = 0;
            }
        }
        return pass;
    }

    /** Value expression {@code v} at row {@code i}: a product of affine factors of columns. */
    static double value(int v, int i, int cap, IntArray colKind, IntArray colSlot, IntArray factorCol, DoubleArray factorA,
            DoubleArray factorB, IntArray ints, LongArray longs, DoubleArray doubles) {
        double product = 1.0;
        for (int f = 0; f < FACTORS; f++) {
            int c = factorCol.get(v * FACTORS + f);
            if (c != -2) {
                double x = 1.0;
                if (c >= 0) {
                    x = column(c, i, cap, colKind, colSlot, ints, longs, doubles);
                }
                product = product * (factorA.get(v * FACTORS + f) * x + factorB.get(v * FACTORS + f));
            }
        }
        return product;
    }

    /**
     * On the load: packs each string of the strings column just read (cuDF layout) into a long that
     * orders as the string does, its first 8 bytes big-endian; flags {@code column} when a string is
     * longer than 8 bytes or holds a zero byte.
     */
    static void packStrings(KernelContext context, IntArray params, IntArray offsets, ByteArray chars, int column, int slot,
            LongArray longs, IntArray tooLong, ByteArray lengths) {
        int i = context.globalIdx;
        int rows = params.get(P_ROWS);
        int cap = params.get(P_CAP);
        if (i < rows && params.get(P_LOAD) == 1) {
            int start = offsets.get(i);
            int end = offsets.get(i + 1);
            if (end - start > 8) {
                tooLong.set(column, 1);
            }
            long packed = 0;
            for (int b = 0; b < 8; b++) {
                packed = packed << 8;
                if (start + b < end) {
                    int byteValue = chars.get(start + b) & 0xFF;
                    if (byteValue == 0) {
                        // A zero byte packs as the padding does: such a column cannot be compared packed.
                        tooLong.set(column, 1);
                    }
                    packed = packed | byteValue;
                }
            }
            longs.set(slot * cap + i, packed);
            // The length, up to 9: enough to tell a string from a bound of up to 8 bytes.
            int length = end - start;
            if (length > 9) {
                length = 9;
            }
            lengths.set(slot * cap + i, (byte) length);
        }
    }

    /** Once, after the load: each string column's code, its value's index in the column's dictionary. */
    static void encode(KernelContext context, IntArray params, LongArray longs, LongArray dict, IntArray dictSize, IntArray codes) {
        int i = context.globalIdx;
        int rows = params.get(P_ROWS);
        int cap = params.get(P_CAP);
        if (i < rows && params.get(P_ENCODE) == 1) {
            int strings = params.get(P_STRINGS);
            int first = params.get(P_FIRST_STRING);
            for (int s = 0; s < strings; s++) {
                int n = dictSize.get(s);
                int code = -1;
                if (n <= DICT) {
                    long x = longs.get((first + s) * cap + i);
                    for (int d = 0; d < n; d++) {
                        if (dict.get(s * DICT + d) == x) {
                            code = d;
                        }
                    }
                }
                codes.set(s * cap + i, code);
            }
        }
    }

    /**
     * The dense path: each thread strides over the rows, and for each row that passes adds every
     * value into its own accumulators for the row's group, in local memory; then the block sums
     * its threads' accumulators into one partial per slot.
     */
    static void dense(KernelContext context, IntArray params, IntArray colKind, IntArray colSlot, ByteArray lengths, IntArray pred, DoubleArray predConst,
            LongArray predBits, IntArray keyString, LongArray keyInfo, IntArray factorCol, DoubleArray factorA, DoubleArray factorB, IntArray ints,
            LongArray longs, DoubleArray doubles, IntArray codes, DoubleArray partials, IntArray valueOp) {
        double[] acc = context.allocateDoubleLocalArray(DENSE_THREADS * SLOTS);
        int t = context.localIdx;
        int mode = params.get(P_MODE);
        int base = t * SLOTS;
        int all = params.get(P_VALUES);
        if (all < 1) {
            all = 1;
        }
        for (int s = 0; s < SLOTS; s++) {
            acc[base + s] = initial(valueOp.get(s % all));
        }
        if (mode == DENSE) {
            int rows = params.get(P_ROWS);
            int cap = params.get(P_CAP);
            int nKeys = params.get(P_KEYS);
            int nValues = params.get(P_VALUES);
            int total = DENSE_BLOCKS * DENSE_THREADS;
            for (int i = context.globalIdx; i < rows; i += total) {
                if (passes(i, cap, params.get(P_PREDS), colKind, colSlot, lengths, pred, predConst, predBits, ints, longs, doubles) == 1) {
                    // A key's code: its dictionary code (a string), or its value less the range's low (a number).
                    int group = 0;
                    int inRange = 1;
                    for (int k = 0; k < nKeys; k++) {
                        int ks = keyString.get(k);
                        long code;
                        if (ks >= 0) {
                            code = codes.get(ks * cap + i);
                        } else {
                            int c = -ks - 1;
                            int at = colSlot.get(c) * cap + i;
                            long x;
                            if (colKind.get(c) == INT) {
                                x = ints.get(at);
                            } else {
                                x = longs.get(at);
                            }
                            code = x - keyInfo.get(3 * k + 1);
                            if (code < 0 || code >= keyInfo.get(3 * k + 2)) {
                                inRange = 0;
                                code = 0;
                            }
                        }
                        group = group + (int) code * (int) keyInfo.get(3 * k);
                    }
                    if (inRange == 0) {
                        // Outside the range planning gave: the host answers on the hashed path instead.
                        partials.set(DENSE_BLOCKS * SLOTS, 1.0);
                        nValues = 0;
                    }
                    int slot = base + group * nValues;
                    for (int v = 0; v < nValues; v++) {
                        acc[slot + v] = combine(valueOp.get(v), acc[slot + v],
                                value(v, i, cap, colKind, colSlot, factorCol, factorA, factorB, ints, longs, doubles));
                    }
                }
            }
        }
        context.localBarrier();
        if (t < SLOTS && mode == DENSE) {
            int op = valueOp.get(t % all);
            double sum = initial(op);
            for (int j = 0; j < DENSE_THREADS; j++) {
                sum = combine(op, sum, acc[j * SLOTS + t]);
            }
            partials.set(context.groupIdx * SLOTS + t, sum);
        }
    }

    /** The dense path's last step: each slot summed over the blocks. */
    static void reduceSlots(KernelContext context, IntArray params, DoubleArray partials, DoubleArray slots, IntArray valueOp) {
        int t = context.globalIdx;
        if (t < SLOTS && params.get(P_MODE) == DENSE) {
            int all = params.get(P_VALUES);
            if (all < 1) {
                all = 1;
            }
            int op = valueOp.get(t % all);
            double sum = initial(op);
            for (int b = 0; b < DENSE_BLOCKS; b++) {
                sum = combine(op, sum, partials.get(b * SLOTS + t));
            }
            slots.set(t, sum);
            if (t == 0) {
                slots.set(SLOTS, partials.get(DENSE_BLOCKS * SLOTS));
                partials.set(DENSE_BLOCKS * SLOTS, 0.0);
            }
        }
    }

    /**
     * The hashed path, for the rows {@code [offset, offset + chunkRows)}: each row's group keys
     * (the sentinel when it does not pass) and values, at chunk stride.
     */
    static void evaluate(KernelContext context, IntArray params, IntArray colKind, IntArray colSlot, ByteArray lengths, IntArray pred, DoubleArray predConst,
            LongArray predBits, IntArray keyCol, IntArray factorCol, DoubleArray factorA, DoubleArray factorB, IntArray ints, LongArray longs,
            DoubleArray doubles, LongArray keys, DoubleArray values) {
        int j = context.globalIdx;
        int chunk = params.get(P_CHUNK);
        if (j < params.get(P_CHUNK_ROWS) && params.get(P_MODE) == HASHED) {
            int cap = params.get(P_CAP);
            int i = params.get(P_OFFSET) + j;
            int pass = passes(i, cap, params.get(P_PREDS), colKind, colSlot, lengths, pred, predConst, predBits, ints, longs, doubles);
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
                keys.set(k * chunk + j, pass == 1 ? key : SENTINEL);
            }
            int nValues = params.get(P_VALUES);
            for (int v = 0; v < nValues; v++) {
                values.set(v * chunk + j, value(v, i, cap, colKind, colSlot, factorCol, factorA, factorB, ints, longs, doubles));
            }
        }
    }

    /** The hashed path: copies a chunk's first groups into the small arrays the host reads. */
    static void collectGroups(KernelContext context, IntArray params, IntArray groups, LongArray outKeys, DoubleArray outResults,
            int maxGroups, LongArray groupKeys, DoubleArray groupResults) {
        int g = context.globalIdx;
        if (params.get(P_MODE) == HASHED) {
            int chunk = params.get(P_CHUNK);
            int n = groups.get(0);
            if (g < n && g < maxGroups) {
                int nKeys = params.get(P_KEYS);
                for (int k = 0; k < nKeys; k++) {
                    groupKeys.set(k * maxGroups + g, outKeys.get(k * chunk + g));
                }
                int nValues = params.get(P_VALUES);
                for (int v = 0; v < nValues; v++) {
                    groupResults.set(v * maxGroups + g, outResults.get(v * chunk + g));
                }
            }
        }
    }

    private Kernels() {}
}
