package ai.beestream.trinojit;

import io.trino.plugin.iceberg.IcebergColumnHandle;
import io.trino.plugin.iceberg.IcebergTableHandle;
import io.trino.plugin.iceberg.TableType;
import io.trino.spi.connector.AggregateFunction;
import io.trino.spi.connector.AggregationApplicationResult;
import io.trino.spi.connector.Assignment;
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.connector.ColumnMetadata;
import io.trino.spi.connector.ConnectorMetadata;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.connector.ConnectorTableHandle;
import io.trino.spi.connector.ConnectorTableProperties;
import io.trino.spi.connector.Constraint;
import io.trino.spi.connector.ConstraintApplicationResult;
import io.trino.spi.connector.ProjectionApplicationResult;
import io.trino.spi.expression.Call;
import io.trino.spi.expression.ConnectorExpression;
import io.trino.spi.expression.Constant;
import io.trino.spi.expression.FunctionName;
import io.trino.spi.expression.Variable;
import io.trino.spi.predicate.Domain;
import io.trino.spi.predicate.Range;
import io.trino.spi.predicate.TupleDomain;
import io.trino.spi.type.BigintType;
import io.trino.spi.type.DateType;
import io.trino.spi.type.DoubleType;
import io.trino.spi.type.IntegerType;
import io.trino.spi.type.Type;
import io.trino.spi.type.VarcharType;

import java.lang.reflect.InvocationHandler;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static io.trino.spi.expression.StandardFunctions.ADD_FUNCTION_NAME;
import static io.trino.spi.expression.StandardFunctions.AND_FUNCTION_NAME;
import static io.trino.spi.expression.StandardFunctions.LIKE_FUNCTION_NAME;
import static io.trino.spi.expression.StandardFunctions.CAST_FUNCTION_NAME;
import static io.trino.spi.expression.StandardFunctions.MULTIPLY_FUNCTION_NAME;
import static io.trino.spi.expression.StandardFunctions.NEGATE_FUNCTION_NAME;
import static io.trino.spi.expression.StandardFunctions.SUBTRACT_FUNCTION_NAME;

/**
 * The Iceberg connector's metadata with three operations taken over.
 *
 * <ul>
 *   <li>{@code applyFilter}: single-range predicates over null-free numeric and date columns are
 *       enforced by this connector -- on the device under a pushed aggregation, on the scan's pages
 *       otherwise -- so that an aggregation over a filtered table can be pushed down at all.
 *   <li>{@code applyProjection}: products of affine factors of null-free DOUBLE columns become
 *       columns this connector computes.
 *   <li>{@code applyAggregation}: {@code sum}, {@code avg} and {@code count} grouped by up to four
 *       columns run on the device, when the table's current snapshot has no delete files.
 * </ul>
 *
 * Every other call goes to the Iceberg connector with this connector's handles unwrapped, so DML,
 * time travel, statistics and plain scans behave as the Iceberg connector's do.
 */
final class JitMetadata implements InvocationHandler {

    private static final io.airlift.log.Logger LOG = io.airlift.log.Logger.get(JitMetadata.class);

    static final int FACTORS = 4;
    static final int EQ = 0;
    static final int LT = 2;
    static final int LE = 3;
    static final int GT = 4;
    static final int GE = 5;
    /** Set in a predicate's operator: compare packed strings, unsigned, as Trino orders varchar bytes. */
    static final int UNSIGNED = 8;
    /** Bounds a table's predicates may have in all, so that an {@code IN} list of a few dozen values fits. */
    static final int MAX_BOUNDS = 64;

    /** Pushdowns that would change what the scan returns: declined on a handle this connector extended. */
    private static final Set<String> DECLINED =
            Set.of("applyLimit", "applyTopN", "applySample", "applyTableScanRedirect", "applyJoin", "applyTableFunction");

    private final ConnectorMetadata delegate;
    private final IcebergTables tables;

    private JitMetadata(ConnectorMetadata delegate, IcebergTables tables) {
        this.delegate = delegate;
        this.tables = tables;
    }

    static ConnectorMetadata wrap(ConnectorMetadata delegate, IcebergTables tables) {
        return (ConnectorMetadata) Proxy.newProxyInstance(
                JitMetadata.class.getClassLoader(), new Class<?>[] {ConnectorMetadata.class}, new JitMetadata(delegate, tables));
    }

    @Override
    @SuppressWarnings("unchecked")
    public Object invoke(Object proxy, Method method, Object[] args) throws Throwable {
        if (method.getDeclaringClass() == Object.class) {
            return switch (method.getName()) {
                case "equals" -> proxy == args[0];
                case "hashCode" -> System.identityHashCode(proxy);
                default -> "JitMetadata(" + delegate + ")";
            };
        }
        String name = method.getName();
        int arity = args == null ? 0 : args.length;
        if (name.equals("applyFilter") && arity == 3) {
            return applyFilter((ConnectorSession) args[0], (ConnectorTableHandle) args[1], (Constraint) args[2]);
        }
        if (name.equals("applyProjection") && arity == 4) {
            return applyProjection((ConnectorSession) args[0], (ConnectorTableHandle) args[1],
                    (List<ConnectorExpression>) args[2], (Map<String, ColumnHandle>) args[3]);
        }
        if (name.equals("applyAggregation") && arity == 5) {
            return applyAggregation((ConnectorSession) args[0], (ConnectorTableHandle) args[1],
                    (List<AggregateFunction>) args[2], (Map<String, ColumnHandle>) args[3], (List<List<ColumnHandle>>) args[4]);
        }
        if (DECLINED.contains(name) && hasJitHandle(args)) {
            return Optional.empty();
        }
        if (name.equals("getColumnMetadata") && arity == 3 && args[2] instanceof JitColumnHandle column) {
            return new ColumnMetadata(column.name(), column.type());
        }
        if (name.equals("getTableProperties") && arity == 2 && args[1] instanceof JitTableHandle jit && jit.aggregation().isPresent()) {
            return new ConnectorTableProperties();
        }
        Object[] unwrapped = args == null ? null : args.clone();
        for (int i = 0; i < arity; i++) {
            if (unwrapped[i] instanceof JitTableHandle jit) {
                unwrapped[i] = jit.base();
            }
        }
        try {
            return method.invoke(delegate, unwrapped);
        } catch (InvocationTargetException e) {
            throw e.getCause();
        }
    }

    private static boolean hasJitHandle(Object[] args) {
        if (args != null) {
            for (Object arg : args) {
                if (arg instanceof JitTableHandle) {
                    return true;
                }
            }
        }
        return false;
    }

    /** The table's current snapshot, when the handle reads it and the device could answer for it; else null. */
    private IcebergTables.Snapshot snapshot(ConnectorTableHandle base) {
        if (!(base instanceof IcebergTableHandle iceberg) || iceberg.getTableType() != TableType.DATA) {
            return null;
        }
        IcebergTables.Snapshot snapshot = tables.current(iceberg.getSchemaTableName());
        if (snapshot == null || iceberg.getSnapshotId().isEmpty() || iceberg.getSnapshotId().getAsLong() != snapshot.snapshotId()) {
            return null;
        }
        return snapshot;
    }

    private Optional<ConstraintApplicationResult<ConnectorTableHandle>> applyFilter(
            ConnectorSession session, ConnectorTableHandle handle, Constraint constraint) {
        JitTableHandle jit = handle instanceof JitTableHandle j ? j : null;
        if (jit != null && jit.aggregation().isPresent()) {
            return Optional.empty();
        }
        ConnectorTableHandle base = JitTableHandle.base(handle);
        Optional<ConstraintApplicationResult<ConnectorTableHandle>> iceberg = delegate.applyFilter(session, base, constraint);
        ConnectorTableHandle newBase = iceberg.map(ConstraintApplicationResult::getHandle).orElse(base);

        IcebergTables.Snapshot snapshot = snapshot(newBase);
        if (snapshot != null && snapshot.deletes()) {
            // The device never answers for a table with delete files: Iceberg filters its scans faster.
            snapshot = null;
        }
        List<JitPredicate> predicates = new ArrayList<>(jit == null ? List.of() : jit.predicates());
        Map<String, ColumnHandle> sources = new LinkedHashMap<>(jit == null ? Map.of() : jit.sources());
        Map<ColumnHandle, Domain> remaining = new HashMap<>();
        boolean claimed = false;
        int clause = predicates.stream().mapToInt(JitPredicate::clause).max().orElse(-1) + 1;
        // Clauses the handle enforces already: the optimizer offers the same constraint again.
        Set<List<List<Object>>> enforced = new java.util.HashSet<>();
        for (int c = 0; c < clause; c++) {
            int at = c;
            enforced.add(signature(predicates.stream().filter(x -> x.clause() == at).toList()));
        }
        if (snapshot != null && constraint.getSummary().getDomains().isPresent()) {
            for (Map.Entry<ColumnHandle, Domain> entry : constraint.getSummary().getDomains().get().entrySet()) {
                List<JitPredicate> translated = entry.getKey() instanceof IcebergColumnHandle column
                        ? predicates(column, entry.getValue(), snapshot, clause)
                        : null;
                if (translated != null && predicates.size() + translated.size() > MAX_BOUNDS) {
                    translated = null;
                }
                if (translated == null) {
                    remaining.put(entry.getKey(), entry.getValue());
                } else if (enforced.add(signature(translated))) {
                    predicates.addAll(translated);
                    clause++;
                    sources.put(((IcebergColumnHandle) entry.getKey()).getName(), entry.getKey());
                    claimed = true;
                }
            }
        }
        // Prefix LIKEs, which Trino keeps in the expression even when it derived their range.
        ConnectorExpression expression = constraint.getExpression();
        if (snapshot != null) {
            List<ConnectorExpression> conjuncts = expression instanceof Call and && and.getFunctionName().equals(AND_FUNCTION_NAME)
                    ? and.getArguments()
                    : List.of(expression);
            List<ConnectorExpression> kept = new ArrayList<>();
            for (ConnectorExpression conjunct : conjuncts) {
                IcebergColumnHandle column = likeColumn(conjunct, constraint.getAssignments());
                List<JitPredicate> translated = column == null ? null : likePrefix(column, conjunct, snapshot, clause);
                if (translated == null || predicates.size() + translated.size() > MAX_BOUNDS) {
                    kept.add(conjunct);
                    continue;
                }
                if (enforced.add(signature(translated))) {
                    predicates.addAll(translated);
                    clause++;
                    sources.put(column.getName(), column);
                }
                claimed = true;
            }
            if (kept.size() != conjuncts.size()) {
                expression = kept.isEmpty() ? Constant.TRUE : kept.size() == 1 ? kept.get(0) : new Call(io.trino.spi.type.BooleanType.BOOLEAN, AND_FUNCTION_NAME, kept);
            }
        }
        if (!claimed) {
            if (iceberg.isEmpty()) {
                return Optional.empty();
            }
            // Iceberg's own result; this connector's earlier predicates stay with the handle.
            ConstraintApplicationResult<ConnectorTableHandle> r = iceberg.get();
            ConnectorTableHandle h = jit == null ? r.getHandle() : new JitTableHandle(r.getHandle(), jit.predicates(), jit.sources(), Optional.empty());
            return Optional.of(new ConstraintApplicationResult<>(h, r.getRemainingFilter(), r.getRemainingExpression().orElse(constraint.getExpression()),
                    r.isPrecalculateStatistics()));
        }
        TupleDomain<ColumnHandle> remainingFilter = constraint.getSummary().isNone() ? TupleDomain.none() : TupleDomain.withColumnDomains(remaining);
        return Optional.of(new ConstraintApplicationResult<>(
                new JitTableHandle(newBase, predicates, sources, Optional.empty()), remainingFilter, expression, false));
    }

    /** A clause's bounds without its number, to compare clauses. */
    private static List<List<Object>> signature(List<JitPredicate> clause) {
        List<List<Object>> out = new ArrayList<>();
        for (JitPredicate p : clause) {
            out.add(List.of(p.column(), p.group() & 0xFFFF, p.op(), p.constant(), p.bits()));
        }
        return out;
    }

    /** The column of {@code column LIKE 'prefix%'}, a base varchar column; else null. */
    private static IcebergColumnHandle likeColumn(ConnectorExpression e, Map<String, ColumnHandle> assignments) {
        if (e instanceof Call call && call.getFunctionName().equals(LIKE_FUNCTION_NAME) && call.getArguments().size() == 2
                && call.getArguments().get(0) instanceof Variable v && assignments.get(v.getName()) instanceof IcebergColumnHandle column
                && column.isBaseColumn() && column.getType() instanceof VarcharType) {
            return column;
        }
        return null;
    }

    /**
     * {@code LIKE 'prefix%'}, with no other wildcard and no escape, as one clause {@code >= prefix AND
     * < next}, {@code next} the smallest string after every string with the prefix; else null.
     */
    private static List<JitPredicate> likePrefix(IcebergColumnHandle column, ConnectorExpression like, IcebergTables.Snapshot snapshot, int clause) {
        if (!(((Call) like).getArguments().get(1) instanceof Constant c) || !(c.getValue() instanceof io.airlift.slice.Slice slice)) {
            return null;
        }
        if (!snapshot.nullFree(column.getName())) {
            return null;
        }
        boolean held = snapshot.columns().stream().anyMatch(x -> x.name().equals(column.getName()) && x.kind() == Handles.PACKED_STRING);
        byte[] pattern = slice.getBytes();
        int n = pattern.length - 1;
        if (!held || n < 1 || n > 8 || pattern[n] != '%') {
            return null;
        }
        for (int i = 0; i < n; i++) {
            if (pattern[i] == '%' || pattern[i] == '_' || pattern[i] == 0) {
                return null;
            }
        }
        byte[] prefix = java.util.Arrays.copyOf(pattern, n);
        int group = clause << 16;
        List<JitPredicate> out = new ArrayList<>();
        out.add(new JitPredicate(column.getName(), group, GE | UNSIGNED, 0, pack(prefix, 0, n)));
        // The next string: the last byte below 0xFF incremented, the bytes after it dropped.
        int last = n - 1;
        while (last >= 0 && (prefix[last] & 0xFF) == 0xFF) {
            last--;
        }
        if (last >= 0) {
            byte[] next = java.util.Arrays.copyOf(prefix, last + 1);
            next[last]++;
            out.add(new JitPredicate(column.getName(), group, LT | UNSIGNED, 0, pack(next, 0, next.length)));
        }
        return out;
    }

    /**
     * A domain as one clause of predicates, its ranges the alternatives: over a null-free numeric or
     * date column, or a null-free string column held packed; else null.
     *
     * <p>A packed string is the value's first 8 bytes. Compared, unsigned, with a bound of at most 8
     * bytes and no zero byte, it decides {@code >=} and {@code <} exactly for any value, and so a
     * prefix ({@code LIKE 'PROMO%'} is {@code >= 'PROMO' AND < 'PROMP'}). Every other comparison
     * needs the column's values themselves to be at most 8 bytes with no zero byte, which the device
     * checks once per snapshot.
     */
    private static List<JitPredicate> predicates(IcebergColumnHandle column, Domain domain, IcebergTables.Snapshot snapshot, int clause) {
        if (!column.isBaseColumn() || !snapshot.nullFree(column.getName())) {
            return null;
        }
        Type type = column.getType();
        boolean string = type instanceof VarcharType;
        if (!(type instanceof DoubleType || type instanceof BigintType || type instanceof IntegerType || type instanceof DateType || string)) {
            return null;
        }
        if (domain.isNone() || domain.getValues().isAll() || domain.isNullAllowed()) {
            return null;
        }
        List<Range> ranges = domain.getValues().getRanges().getOrderedRanges();
        if (ranges.size() > MAX_BOUNDS) {
            return null;
        }
        JitColumnHandle held = null;
        if (string) {
            for (JitColumnHandle c : snapshot.columns()) {
                if (c.name().equals(column.getName()) && c.kind() == Handles.PACKED_STRING) {
                    held = c;
                }
            }
            if (held == null) {
                return null;
            }
        }
        String name = column.getName();
        List<JitPredicate> out = new ArrayList<>();
        boolean needsFit = false;
        for (int r = 0; r < ranges.size(); r++) {
            Range range = ranges.get(r);
            int group = (clause << 16) | r;
            if (range.isSingleValue()) {
                JitPredicate p = bound(name, group, EQ, range.getSingleValue(), string);
                if (p == null) {
                    return null;
                }
                out.add(p);
                needsFit |= string;
                continue;
            }
            if (!range.isLowUnbounded()) {
                JitPredicate p = bound(name, group, range.isLowInclusive() ? GE : GT, range.getLowBoundedValue(), string);
                if (p == null) {
                    return null;
                }
                out.add(p);
                needsFit |= string && !range.isLowInclusive();
            }
            if (!range.isHighUnbounded()) {
                JitPredicate p = bound(name, group, range.isHighInclusive() ? LE : LT, range.getHighBoundedValue(), string);
                if (p == null) {
                    return null;
                }
                out.add(p);
                needsFit |= string && range.isHighInclusive();
            }
        }
        if (out.isEmpty() || (needsFit && !fitsInKey(snapshot, held))) {
            return null;
        }
        return out;
    }

    /** One bound; for a string, null when the bound is longer than 8 bytes or holds a zero byte. */
    private static JitPredicate bound(String column, int group, int op, Object value, boolean string) {
        if (string) {
            byte[] bytes = ((io.airlift.slice.Slice) value).getBytes();
            if (bytes.length > 8) {
                return null;
            }
            for (byte b : bytes) {
                if (b == 0) {
                    return null;
                }
            }
            return new JitPredicate(column, group, op | UNSIGNED, 0, pack(bytes, 0, bytes.length));
        }
        if (value instanceof Double d) {
            return new JitPredicate(column, group, op, d, 0);
        }
        long l = ((Number) value).longValue();
        return new JitPredicate(column, group, op, (double) l, l);
    }

    /** A string's first 8 bytes, big-endian, zero-padded: the device's packed form of it. */
    static long pack(byte[] bytes, int offset, int length) {
        long packed = 0;
        for (int b = 0; b < 8; b++) {
            packed = (packed << 8) | (b < length ? bytes[offset + b] & 0xFFL : 0);
        }
        return packed;
    }

    /** Whether a column held as a long (a packed string, unsigned) passes the bound, as the device decides it. */
    static boolean testLong(long x, JitPredicate p) {
        int op = p.op();
        if ((op & UNSIGNED) != 0) {
            return compare(Long.compareUnsigned(x, p.bits()), op & ~UNSIGNED);
        }
        return compare(Long.compare(x, p.bits()), op);
    }

    /** Whether a column held as a double, or an int, passes the bound, as the device decides it. */
    static boolean testDouble(double x, JitPredicate p) {
        double k = p.constant();
        return switch (p.op()) {
            case EQ -> x == k;
            case LT -> x < k;
            case LE -> x <= k;
            case GT -> x > k;
            case GE -> x >= k;
            default -> false;
        };
    }

    private static boolean compare(int c, int op) {
        return switch (op) {
            case EQ -> c == 0;
            case LT -> c < 0;
            case LE -> c <= 0;
            case GT -> c > 0;
            case GE -> c >= 0;
            default -> false;
        };
    }

    private Optional<ProjectionApplicationResult<ConnectorTableHandle>> applyProjection(
            ConnectorSession session,
            ConnectorTableHandle handle,
            List<ConnectorExpression> projections,
            Map<String, ColumnHandle> assignments) {
        JitTableHandle jit = handle instanceof JitTableHandle j ? j : null;
        if (jit != null && jit.aggregation().isPresent()) {
            return Optional.empty();
        }
        boolean ownColumns = assignments.values().stream().anyMatch(JitColumnHandle.class::isInstance);
        IcebergTables.Snapshot snapshot = snapshot(JitTableHandle.base(handle));
        if (snapshot != null && snapshot.deletes()) {
            snapshot = null;
        }
        List<ConnectorExpression> newProjections = new ArrayList<>();
        Map<String, Assignment> newAssignments = new LinkedHashMap<>();
        Map<String, ColumnHandle> sources = new LinkedHashMap<>(jit == null ? Map.of() : jit.sources());
        boolean pushed = false;
        int n = 0;
        for (ConnectorExpression projection : projections) {
            if (projection instanceof Variable v) {
                ColumnHandle column = assignments.get(v.getName());
                newAssignments.putIfAbsent(v.getName(), new Assignment(v.getName(), column, v.getType()));
                newProjections.add(v);
                continue;
            }
            List<Factor> factors = snapshot == null ? null : factors(projection, assignments, snapshot);
            if (factors == null || factors.size() > FACTORS || !(projection.getType() instanceof DoubleType)) {
                if (ownColumns) {
                    return Optional.empty();
                }
                return iceberg(session, handle, jit, projections, assignments);
            }
            List<String> cols = new ArrayList<>();
            List<Double> a = new ArrayList<>();
            List<Double> b = new ArrayList<>();
            for (Factor f : factors) {
                cols.add(f.column() == null ? null : f.column().getName());
                a.add(f.a());
                b.add(f.b());
                if (f.column() != null) {
                    sources.put(f.column().getName(), f.column());
                }
            }
            String name = "expr$" + n++ + "$" + Integer.toHexString(projection.toString().hashCode());
            JitColumnHandle expr =
                    new JitColumnHandle(name, DoubleType.DOUBLE, -1, Handles.DOUBLE, Optional.of(new JitExpression(cols, a, b)), Optional.empty());
            newAssignments.put(name, new Assignment(name, expr, DoubleType.DOUBLE));
            newProjections.add(new Variable(name, DoubleType.DOUBLE));
            pushed = true;
        }
        if (!pushed) {
            return ownColumns ? Optional.empty() : iceberg(session, handle, jit, projections, assignments);
        }
        ConnectorTableHandle base = JitTableHandle.base(handle);
        JitTableHandle result = new JitTableHandle(base, jit == null ? List.of() : jit.predicates(), sources, Optional.empty());
        return Optional.of(new ProjectionApplicationResult<>(result, newProjections, new ArrayList<>(newAssignments.values()), false));
    }

    /** The Iceberg connector's projection pushdown, keeping this connector's predicates. */
    private Optional<ProjectionApplicationResult<ConnectorTableHandle>> iceberg(
            ConnectorSession session, ConnectorTableHandle handle, JitTableHandle jit,
            List<ConnectorExpression> projections, Map<String, ColumnHandle> assignments) {
        Optional<ProjectionApplicationResult<ConnectorTableHandle>> r =
                delegate.applyProjection(session, JitTableHandle.base(handle), projections, assignments);
        if (r.isEmpty() || jit == null) {
            return r;
        }
        ProjectionApplicationResult<ConnectorTableHandle> p = r.get();
        return Optional.of(new ProjectionApplicationResult<>(
                new JitTableHandle(p.getHandle(), jit.predicates(), jit.sources(), Optional.empty()),
                p.getProjections(), p.getAssignments(), p.isPrecalculateStatistics()));
    }

    /** One factor {@code a * column + b}; column null for the constant 1. */
    record Factor(IcebergColumnHandle column, double a, double b) {}

    /** The expression as a product of affine factors over null-free DOUBLE base columns, or null. */
    private static List<Factor> factors(ConnectorExpression e, Map<String, ColumnHandle> assignments, IcebergTables.Snapshot snapshot) {
        if (e instanceof Constant c && c.getValue() instanceof Number num && c.getType() instanceof DoubleType) {
            return List.of(new Factor(null, 0, num.doubleValue()));
        }
        if (e instanceof Variable v) {
            if (assignments.get(v.getName()) instanceof IcebergColumnHandle column && column.isBaseColumn()
                    && column.getType() instanceof DoubleType && snapshot.nullFree(column.getName())) {
                return List.of(new Factor(column, 1, 0));
            }
            return null;
        }
        if (!(e instanceof Call call)) {
            return null;
        }
        FunctionName fn = call.getFunctionName();
        List<ConnectorExpression> args = call.getArguments();
        if (fn.equals(MULTIPLY_FUNCTION_NAME)) {
            List<Factor> left = factors(args.get(0), assignments, snapshot);
            List<Factor> right = factors(args.get(1), assignments, snapshot);
            if (left == null || right == null) {
                return null;
            }
            List<Factor> all = new ArrayList<>(left);
            all.addAll(right);
            return all;
        }
        if (fn.equals(ADD_FUNCTION_NAME) || fn.equals(SUBTRACT_FUNCTION_NAME)) {
            Factor left = affine(args.get(0), assignments, snapshot);
            Factor right = affine(args.get(1), assignments, snapshot);
            if (left == null || right == null || (left.column() != null && right.column() != null)) {
                return null;
            }
            double sign = fn.equals(ADD_FUNCTION_NAME) ? 1 : -1;
            IcebergColumnHandle column = left.column() != null ? left.column() : right.column();
            return List.of(new Factor(column, left.a() + sign * right.a(), left.b() + sign * right.b()));
        }
        if (fn.equals(NEGATE_FUNCTION_NAME)) {
            Factor inner = affine(args.get(0), assignments, snapshot);
            return inner == null ? null : List.of(new Factor(inner.column(), -inner.a(), -inner.b()));
        }
        if (fn.equals(CAST_FUNCTION_NAME) && args.get(0).getType() instanceof DoubleType) {
            return factors(args.get(0), assignments, snapshot);
        }
        if (fn.equals(CAST_FUNCTION_NAME) && args.get(0) instanceof Constant c && c.getValue() instanceof Long l && e.getType() instanceof DoubleType) {
            return List.of(new Factor(null, 0, l.doubleValue()));
        }
        return null;
    }

    /** The expression as one affine factor ({@code a*x+b} or a constant), or null. */
    private static Factor affine(ConnectorExpression e, Map<String, ColumnHandle> assignments, IcebergTables.Snapshot snapshot) {
        List<Factor> f = factors(e, assignments, snapshot);
        if (f == null || f.size() != 1) {
            return null;
        }
        Factor one = f.get(0);
        return one.column() == null ? new Factor(null, 0, one.a() + one.b()) : one;
    }

    /** Snapshot and string column to whether all its values fit in 8 bytes: decided once, on the device. */
    private static final Map<String, Boolean> FITS = new java.util.concurrent.ConcurrentHashMap<>();

    /** Whether a string column can be a device group key: every value in 8 bytes. A failed check is a no. */
    private static boolean fitsInKey(IcebergTables.Snapshot snapshot, JitColumnHandle column) {
        return FITS.computeIfAbsent(snapshot.metadataLocation() + "#" + column.name(), key -> {
            Map<String, Object> request = new HashMap<>();
            request.put("op", "fits");
            request.put("table", snapshot.metadataLocation());
            request.put("files", snapshot.files());
            request.put("rows", snapshot.rows());
            request.put("columns", List.of(new int[] {column.fileIndex(), column.kind()}));
            request.put("chars", snapshot.rows() * 2 + (1 << 20));
            try {
                return (Boolean) EngineBridge.engine().apply(request).get("fits");
            } catch (RuntimeException e) {
                LOG.warn(e, "Group key %s stays with Iceberg: the device could not check its values", column.name());
                return false;
            }
        });
    }

    private Optional<AggregationApplicationResult<ConnectorTableHandle>> applyAggregation(
            ConnectorSession session,
            ConnectorTableHandle handle,
            List<AggregateFunction> aggregates,
            Map<String, ColumnHandle> assignments,
            List<List<ColumnHandle>> groupingSets) {
        JitTableHandle jit = handle instanceof JitTableHandle j ? j : null;
        if ((jit != null && jit.aggregation().isPresent()) || groupingSets.size() != 1 || groupingSets.get(0).size() > 4) {
            return Optional.empty();
        }
        ConnectorTableHandle base = JitTableHandle.base(handle);
        IcebergTables.Snapshot snapshot = snapshot(base);
        // The device reads every data file of the snapshot: it cannot honour Iceberg's own pruning
        // predicates, a limit, or delete files.
        if (snapshot == null || snapshot.deletes()) {
            return Optional.empty();
        }
        IcebergTableHandle iceberg = (IcebergTableHandle) base;
        if (!iceberg.getEnforcedPredicate().isAll() || iceberg.getLimit().isPresent()) {
            return Optional.empty();
        }
        Map<String, JitColumnHandle> fileColumns = new HashMap<>();
        for (JitColumnHandle c : snapshot.columns()) {
            fileColumns.put(c.name(), c);
        }
        List<JitColumnHandle> groupBy = new ArrayList<>();
        for (ColumnHandle h : groupingSets.get(0)) {
            if (!(h instanceof IcebergColumnHandle c) || !c.isBaseColumn() || !snapshot.nullFree(c.getName())) {
                return Optional.empty();
            }
            JitColumnHandle column = fileColumns.get(c.getName());
            if (column == null || column.kind() == Handles.DOUBLE || column.kind() < 0) {
                return Optional.empty();
            }
            if (column.kind() == Handles.PACKED_STRING && !fitsInKey(snapshot, column)) {
                return Optional.empty();
            }
            groupBy.add(column);
        }
        List<JitColumnHandle> outputs = new ArrayList<>();
        List<ConnectorExpression> projections = new ArrayList<>();
        List<Assignment> newAssignments = new ArrayList<>();
        for (int i = 0; i < aggregates.size(); i++) {
            AggregateFunction f = aggregates.get(i);
            if (f.isDistinct() || f.getFilter().isPresent() || !f.getSortItems().isEmpty()) {
                return Optional.empty();
            }
            String fn = f.getFunctionName();
            Optional<JitColumnHandle> argument = Optional.empty();
            if (!f.getArguments().isEmpty()) {
                if (f.getArguments().size() != 1 || !(f.getArguments().get(0) instanceof Variable v)) {
                    return Optional.empty();
                }
                ColumnHandle h = assignments.get(v.getName());
                JitColumnHandle c;
                if (h instanceof JitColumnHandle own) {
                    c = own;
                } else if (h instanceof IcebergColumnHandle col && col.isBaseColumn() && snapshot.nullFree(col.getName())
                        && fileColumns.containsKey(col.getName())) {
                    c = fileColumns.get(col.getName());
                } else {
                    return Optional.empty();
                }
                boolean value = c.type() instanceof DoubleType;
                if (!value && !fn.equals("count")) {
                    return Optional.empty();
                }
                argument = Optional.of(c);
            }
            Type output = f.getOutputType();
            boolean ok = switch (fn) {
                case "sum", "avg" -> argument.isPresent() && output instanceof DoubleType;
                case "count" -> output instanceof BigintType;
                default -> false;
            };
            if (!ok) {
                return Optional.empty();
            }
            String name = "agg$" + i;
            JitColumnHandle agg = new JitColumnHandle(name, output, -1, -1, Optional.empty(), Optional.of(new JitAggregate(fn, argument)));
            outputs.add(agg);
            projections.add(new Variable(name, output));
            newAssignments.add(new Assignment(name, agg, output));
        }
        // count(*) alone over the whole table: Iceberg answers it from the manifests.
        if (groupBy.isEmpty() && (jit == null || jit.predicates().isEmpty())
                && aggregates.stream().allMatch(f -> f.getFunctionName().equals("count") && f.getArguments().isEmpty())) {
            return Optional.empty();
        }
        // The group keys stay the scan's Iceberg columns (no new handles); the page source finds them
        // among the aggregation's group-by by name.
        Map<ColumnHandle, ColumnHandle> grouping = Map.of();
        JitTableHandle aggregated = new JitTableHandle(base, jit == null ? List.of() : jit.predicates(),
                jit == null ? Map.of() : jit.sources(), Optional.of(new JitAggregation(groupBy, outputs)));
        return Optional.of(new AggregationApplicationResult<>(aggregated, projections, newAssignments, grouping, false));
    }
}
