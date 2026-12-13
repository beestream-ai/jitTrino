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
    /** Set in a predicate's operator: the bound is another column of the row ({@link JitPredicate#other}). */
    static final int COLUMN = 16;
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
        if (name.equals("applyJoin") && arity == 8) {
            return applyJoin((ConnectorSession) args[0], (io.trino.spi.connector.JoinType) args[1], (ConnectorTableHandle) args[2],
                    (ConnectorTableHandle) args[3], (ConnectorExpression) args[4], (Map<String, ColumnHandle>) args[5],
                    (Map<String, ColumnHandle>) args[6], (io.trino.spi.connector.JoinStatistics) args[7]);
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
        if (hasJoinHandle(args)) {
            return joinCall(method, args);
        }
        if (name.equals("getTableStatistics") && arity == 2 && args[1] instanceof JitTableHandle jit && jit.aggregation().isEmpty()
                && !jit.predicates().isEmpty()) {
            return filteredStatistics((ConnectorSession) args[0], jit);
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

    /**
     * The Iceberg table's statistics with the row count scaled by this connector's predicates, which
     * the plan no longer holds as a filter: each clause's ranges as fractions of the column's range
     * (uniformly), an equality as one distinct value, a string clause as half the rows.
     */
    private io.trino.spi.statistics.TableStatistics filteredStatistics(ConnectorSession session, JitTableHandle jit) {
        io.trino.spi.statistics.TableStatistics stats = delegate.getTableStatistics(session, jit.base());
        if (stats.getRowCount().isUnknown()) {
            return stats;
        }
        double fraction = 1;
        IcebergTables.Snapshot snapshot = snapshot(jit.base());
        List<JitPredicate> predicates = jit.predicates();
        for (int p = 0; p < predicates.size(); ) {
            int clause = predicates.get(p).clause();
            io.trino.spi.statistics.ColumnStatistics column = stats.getColumnStatistics().get(jit.sources().get(predicates.get(p).column()));
            double clauseFraction = 0;
            while (p < predicates.size() && predicates.get(p).clause() == clause) {
                int group = predicates.get(p).group();
                double low = Double.NEGATIVE_INFINITY;
                double high = Double.POSITIVE_INFINITY;
                boolean equality = false;
                boolean string = false;
                for (; p < predicates.size() && predicates.get(p).group() == group; p++) {
                    JitPredicate bound = predicates.get(p);
                    string |= (bound.op() & UNSIGNED) != 0;
                    string |= (bound.op() & COLUMN) != 0;
                    switch (bound.op() & ~UNSIGNED & ~COLUMN) {
                        case EQ -> equality = true;
                        case GT, GE -> low = Math.max(low, bound.constant());
                        case LT, LE -> high = Math.min(high, bound.constant());
                        default -> {
                        }
                    }
                }
                double[] range = snapshot == null ? null : snapshot.range(predicates.get(p - 1).column());
                double f;
                if (string || range == null) {
                    f = 0.5;
                } else if (equality) {
                    io.trino.spi.statistics.Estimate distinct = column == null ? io.trino.spi.statistics.Estimate.unknown() : column.getDistinctValuesCount();
                    f = distinct.isUnknown() || distinct.getValue() < 1 ? 0.1 : 1 / distinct.getValue();
                } else {
                    double min = range[0];
                    double max = range[1];
                    double width = max - min;
                    f = width <= 0 ? 1 : Math.max(0, Math.min(max, high) - Math.max(min, low)) / width;
                }
                clauseFraction += f;
            }
            fraction *= Math.min(1, clauseFraction);
        }
        io.trino.spi.statistics.TableStatistics.Builder builder = io.trino.spi.statistics.TableStatistics.builder()
                .setRowCount(io.trino.spi.statistics.Estimate.of(stats.getRowCount().getValue() * fraction));
        stats.getColumnStatistics().forEach(builder::setColumnStatistics);
        return builder.build();
    }

    private static boolean hasJoinHandle(Object[] args) {
        if (args != null) {
            for (Object arg : args) {
                if (arg instanceof JitJoinHandle) {
                    return true;
                }
            }
        }
        return false;
    }

    /**
     * A call on a join this connector answers: no properties or statistics, and no further pushdown
     * besides projections; anything else as on the probe table.
     */
    private Object joinCall(Method method, Object[] args) throws Throwable {
        switch (method.getName()) {
            case "getTableProperties" -> {
                return new ConnectorTableProperties();
            }
            case "getTableStatistics" -> {
                double rows = estimatedRows((ConnectorSession) args[0], (JitJoinHandle) args[1]);
                return Double.isNaN(rows)
                        ? io.trino.spi.statistics.TableStatistics.empty()
                        : io.trino.spi.statistics.TableStatistics.builder().setRowCount(io.trino.spi.statistics.Estimate.of(rows)).build();
            }
            case "getColumnHandles" -> {
                Map<String, ColumnHandle> columns = new LinkedHashMap<>();
                for (JitColumnHandle column : joinColumns((ConnectorSession) args[0], (JitJoinHandle) args[1], "")) {
                    columns.put(column.name(), column);
                }
                return columns;
            }
            default -> {
            }
        }
        if (method.getReturnType() == Optional.class) {
            return Optional.empty();
        }
        Object[] unwrapped = args.clone();
        for (int i = 0; i < unwrapped.length; i++) {
            if (unwrapped[i] instanceof JitJoinHandle join) {
                unwrapped[i] = join.probe().base();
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
                if (arg instanceof JitTableHandle || arg instanceof JitJoinHandle) {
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
        if (handle instanceof JitJoinHandle) {
            return Optional.empty();
        }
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
                IcebergColumnHandle otherColumn = null;
                if (translated == null) {
                    IcebergColumnHandle[] pair = comparedColumns(conjunct, constraint.getAssignments(), snapshot);
                    if (pair != null) {
                        column = pair[0];
                        otherColumn = pair[1];
                        translated = List.of(new JitPredicate(column.getName(), clause << 16, comparison(((Call) conjunct).getFunctionName()) | COLUMN,
                                0, 0, otherColumn.getName()));
                    }
                }
                if (translated == null || predicates.size() + translated.size() > MAX_BOUNDS) {
                    kept.add(conjunct);
                    continue;
                }
                if (enforced.add(signature(translated))) {
                    predicates.addAll(translated);
                    clause++;
                    sources.put(column.getName(), column);
                    if (otherColumn != null) {
                        sources.put(otherColumn.getName(), otherColumn);
                    }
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
            out.add(List.of(p.column(), p.group() & 0xFFFF, p.op(), p.constant(), p.bits(), p.other()));
        }
        return out;
    }

    /** The operator of a comparison function, or -1. */
    private static int comparison(FunctionName fn) {
        if (fn.equals(io.trino.spi.expression.StandardFunctions.LESS_THAN_OPERATOR_FUNCTION_NAME)) {
            return LT;
        }
        if (fn.equals(io.trino.spi.expression.StandardFunctions.LESS_THAN_OR_EQUAL_OPERATOR_FUNCTION_NAME)) {
            return LE;
        }
        if (fn.equals(io.trino.spi.expression.StandardFunctions.GREATER_THAN_OPERATOR_FUNCTION_NAME)) {
            return GT;
        }
        if (fn.equals(io.trino.spi.expression.StandardFunctions.GREATER_THAN_OR_EQUAL_OPERATOR_FUNCTION_NAME)) {
            return GE;
        }
        if (fn.equals(io.trino.spi.expression.StandardFunctions.EQUAL_OPERATOR_FUNCTION_NAME)) {
            return EQ;
        }
        return -1;
    }

    /**
     * The columns of {@code a op b}, two null-free numeric or date base columns of one type that the
     * device holds as numbers; else null.
     */
    private static IcebergColumnHandle[] comparedColumns(ConnectorExpression e, Map<String, ColumnHandle> assignments, IcebergTables.Snapshot snapshot) {
        if (!(e instanceof Call call) || comparison(call.getFunctionName()) < 0 || call.getArguments().size() != 2
                || !(call.getArguments().get(0) instanceof Variable a) || !(call.getArguments().get(1) instanceof Variable b)
                || !(assignments.get(a.getName()) instanceof IcebergColumnHandle x) || !(assignments.get(b.getName()) instanceof IcebergColumnHandle y)) {
            return null;
        }
        if (!x.isBaseColumn() || !y.isBaseColumn() || !x.getType().equals(y.getType()) || !snapshot.nullFree(x.getName()) || !snapshot.nullFree(y.getName())) {
            return null;
        }
        Type type = x.getType();
        if (!(type instanceof DoubleType || type instanceof BigintType || type instanceof IntegerType || type instanceof DateType)) {
            return null;
        }
        return new IcebergColumnHandle[] {x, y};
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
        return held ? prefixBounds(column.getName(), slice.getBytes(), clause << 16) : null;
    }

    /**
     * The pattern {@code 'prefix%'}, with no other wildcard, as bounds of one range over a packed
     * string column: {@code >= prefix AND < next}, {@code next} the smallest string after every
     * string with the prefix; else null.
     */
    private static List<JitPredicate> prefixBounds(String column, byte[] pattern, int group) {
        int n = pattern.length - 1;
        if (n < 1 || n > 8 || pattern[n] != '%') {
            return null;
        }
        for (int i = 0; i < n; i++) {
            if (pattern[i] == '%' || pattern[i] == '_' || pattern[i] == 0) {
                return null;
            }
        }
        byte[] prefix = java.util.Arrays.copyOf(pattern, n);
        List<JitPredicate> out = new ArrayList<>();
        out.add(new JitPredicate(column, group, GE | UNSIGNED, n, pack(prefix, 0, n)));
        // The next string: the last byte below 0xFF incremented, the bytes after it dropped.
        int last = n - 1;
        while (last >= 0 && (prefix[last] & 0xFF) == 0xFF) {
            last--;
        }
        if (last >= 0) {
            byte[] next = java.util.Arrays.copyOf(prefix, last + 1);
            next[last]++;
            out.add(new JitPredicate(column, group, LT | UNSIGNED, next.length, pack(next, 0, next.length)));
        }
        return out;
    }

    /**
     * A domain as one clause of predicates, its ranges the alternatives: over a null-free numeric or
     * date column, or a null-free string column held packed; else null.
     *
     * <p>A packed string is the value's first 8 bytes, and the device keeps its length as well (up
     * to 9). Compared unsigned with a bound of at most 8 bytes and no zero byte, and when the first 8
     * bytes are equal by length, it decides every comparison exactly, for any value.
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
        if (string && snapshot.columns().stream().noneMatch(c -> c.name().equals(column.getName()) && c.kind() == Handles.PACKED_STRING)) {
            return null;
        }
        return rangeBounds(column.getName(), domain.getValues().getRanges().getOrderedRanges(), string, clause);
    }

    /** Ranges of one column as one clause of bounds, a range a group; else null. */
    private static List<JitPredicate> rangeBounds(String name, List<Range> ranges, boolean string, int clause) {
        if (ranges.isEmpty() || ranges.size() > MAX_BOUNDS) {
            return null;
        }
        List<JitPredicate> out = new ArrayList<>();
        for (int r = 0; r < ranges.size(); r++) {
            Range range = ranges.get(r);
            int group = (clause << 16) | r;
            if (range.isAll()) {
                return null;
            }
            if (range.isSingleValue()) {
                JitPredicate p = bound(name, group, EQ, range.getSingleValue(), string);
                if (p == null) {
                    return null;
                }
                out.add(p);
                continue;
            }
            if (!range.isLowUnbounded()) {
                JitPredicate p = bound(name, group, range.isLowInclusive() ? GE : GT, range.getLowBoundedValue(), string);
                if (p == null) {
                    return null;
                }
                out.add(p);
            }
            if (!range.isHighUnbounded()) {
                JitPredicate p = bound(name, group, range.isHighInclusive() ? LE : LT, range.getHighBoundedValue(), string);
                if (p == null) {
                    return null;
                }
                out.add(p);
            }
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
            return new JitPredicate(column, group, op | UNSIGNED, bytes.length, pack(bytes, 0, bytes.length));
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

    /** Whether a string, as its packed first 8 bytes and its length, passes a string bound, as the device decides it. */
    static boolean testString(long packed, int length, JitPredicate p) {
        int c = Long.compareUnsigned(packed, p.bits());
        if (c == 0 && length > p.constant()) {
            c = 1;
        }
        return compare(c, p.op() & ~UNSIGNED);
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
        if (handle instanceof JitJoinHandle join) {
            return joinProjection(join, projections, assignments);
        }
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
            IcebergTables.Snapshot held = snapshot;
            List<Factor> factors = snapshot == null ? null : factors(projection, assignments, h -> h instanceof IcebergColumnHandle c
                    && c.isBaseColumn() && c.getType() instanceof DoubleType && held.nullFree(c.getName()) ? c.getName() : null);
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
                cols.add(f.name());
                a.add(f.a());
                b.add(f.b());
                if (f.column() != null) {
                    sources.put(f.name(), f.column());
                }
            }
            String name = "expr$" + n++ + "$" + Integer.toHexString(projection.toString().hashCode());
            JitColumnHandle expr =
                    new JitColumnHandle(name, DoubleType.DOUBLE, -1, Handles.DOUBLE, Optional.of(new JitExpression(cols, a, b, List.of())), Optional.empty());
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

    /** One factor {@code a * column + b}; column and name null for the constant 1. */
    record Factor(ColumnHandle column, String name, double a, double b) {}

    /**
     * The expression as a product of affine factors over columns {@code resolve} names (null for a
     * column it does not take), or null.
     */
    private static List<Factor> factors(ConnectorExpression e, Map<String, ColumnHandle> assignments,
            java.util.function.Function<ColumnHandle, String> resolve) {
        if (e instanceof Constant c && c.getValue() instanceof Number num && c.getType() instanceof DoubleType) {
            return List.of(new Factor(null, null, 0, num.doubleValue()));
        }
        if (e instanceof Variable v) {
            ColumnHandle column = assignments.get(v.getName());
            String name = column == null ? null : resolve.apply(column);
            return name == null ? null : List.of(new Factor(column, name, 1, 0));
        }
        if (!(e instanceof Call call)) {
            return null;
        }
        FunctionName fn = call.getFunctionName();
        List<ConnectorExpression> args = call.getArguments();
        if (fn.equals(MULTIPLY_FUNCTION_NAME)) {
            List<Factor> left = factors(args.get(0), assignments, resolve);
            List<Factor> right = factors(args.get(1), assignments, resolve);
            if (left == null || right == null) {
                return null;
            }
            List<Factor> all = new ArrayList<>(left);
            all.addAll(right);
            return all;
        }
        if (fn.equals(ADD_FUNCTION_NAME) || fn.equals(SUBTRACT_FUNCTION_NAME)) {
            Factor left = affine(args.get(0), assignments, resolve);
            Factor right = affine(args.get(1), assignments, resolve);
            if (left == null || right == null || (left.column() != null && right.column() != null)) {
                return null;
            }
            double sign = fn.equals(ADD_FUNCTION_NAME) ? 1 : -1;
            Factor col = left.column() != null ? left : right;
            return List.of(new Factor(col.column(), col.name(), left.a() + sign * right.a(), left.b() + sign * right.b()));
        }
        if (fn.equals(NEGATE_FUNCTION_NAME)) {
            Factor inner = affine(args.get(0), assignments, resolve);
            return inner == null ? null : List.of(new Factor(inner.column(), inner.name(), -inner.a(), -inner.b()));
        }
        if (fn.equals(CAST_FUNCTION_NAME) && args.get(0).getType() instanceof DoubleType) {
            return factors(args.get(0), assignments, resolve);
        }
        if (fn.equals(CAST_FUNCTION_NAME) && args.get(0) instanceof Constant c && c.getValue() instanceof Long l && e.getType() instanceof DoubleType) {
            return List.of(new Factor(null, null, 0, l.doubleValue()));
        }
        return null;
    }

    /** The expression as one affine factor ({@code a*x+b} or a constant), or null. */
    private static Factor affine(ConnectorExpression e, Map<String, ColumnHandle> assignments,
            java.util.function.Function<ColumnHandle, String> resolve) {
        List<Factor> f = factors(e, assignments, resolve);
        if (f == null || f.size() != 1) {
            return null;
        }
        Factor one = f.get(0);
        return one.column() == null ? new Factor(null, null, 0, one.a() + one.b()) : one;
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

    /**
     * Whether every value of a column the device holds as a number is a double exactly: an int or
     * a date always, a bigint when the manifests bound it within 2^53.
     */
    private static boolean exactAsDouble(JitColumnHandle column, IcebergTables.Snapshot snapshot) {
        if (!column.fromTable()) {
            return false;
        }
        Type type = column.type();
        if (type instanceof IntegerType || type instanceof DateType) {
            return true;
        }
        if (!(type instanceof BigintType)) {
            return false;
        }
        double[] range = snapshot.range(column.name());
        return range != null && Math.abs(range[0]) <= (1L << 53) && Math.abs(range[1]) <= (1L << 53);
    }

    /** Join output rows above which the join stays with Trino: its outputs come back to the host. */
    static final long MAX_JOIN_ROWS = 8_000_000;

    /** Rows of a join's larger side above which, without Trino's estimate of the join, it stays with Trino. */
    static final long MAX_JOIN_BOUND = 64_000_000;

    /** Snapshot and key column to whether its values are unique: decided once, on the device. */
    private static final Map<String, Boolean> UNIQUE = new java.util.concurrent.ConcurrentHashMap<>();

    /**
     * An inner join on one equality of integer columns, of two tables the device can read: answered
     * on the device when one side's keys are unique (that side builds, the other probes) and Trino
     * estimates at most {@link #MAX_JOIN_ROWS} rows.
     */
    private Optional<io.trino.spi.connector.JoinApplicationResult<ConnectorTableHandle>> applyJoin(
            ConnectorSession session, io.trino.spi.connector.JoinType type, ConnectorTableHandle left, ConnectorTableHandle right,
            ConnectorExpression condition, Map<String, ColumnHandle> leftAssignments, Map<String, ColumnHandle> rightAssignments,
            io.trino.spi.connector.JoinStatistics statistics) {
        LOG.debug("applyJoin %s %s rows=%s left=%s right=%s", type, condition, statistics.getJoinStatistics().map(io.trino.spi.connector.BasicRelationStatistics::getRowCount), statistics.getLeftStatistics().map(io.trino.spi.connector.BasicRelationStatistics::getRowCount), statistics.getRightStatistics().map(io.trino.spi.connector.BasicRelationStatistics::getRowCount));
        if (type != io.trino.spi.connector.JoinType.INNER || !(condition instanceof Call eq)
                || !eq.getFunctionName().equals(io.trino.spi.expression.StandardFunctions.EQUAL_OPERATOR_FUNCTION_NAME)
                || !(eq.getArguments().get(0) instanceof Variable x) || !(eq.getArguments().get(1) instanceof Variable y)) {
            return Optional.empty();
        }
        ColumnHandle leftKey = leftAssignments.containsKey(x.getName()) ? leftAssignments.get(x.getName()) : leftAssignments.get(y.getName());
        ColumnHandle rightKey = rightAssignments.containsKey(y.getName()) ? rightAssignments.get(y.getName()) : rightAssignments.get(x.getName());
        // Trino's estimate of the join's rows; without one, the larger side's: a join whose build keys
        // are unique has at most as many rows as its probe side.
        Optional<Double> rows = statistics.getJoinStatistics().map(io.trino.spi.connector.BasicRelationStatistics::getRowCount);
        Optional<Double> bound = statistics.getLeftStatistics().flatMap(l -> statistics.getRightStatistics()
                .map(r -> Math.max(l.getRowCount(), r.getRowCount())));
        boolean small = rows.isPresent() ? rows.get() <= MAX_JOIN_ROWS : bound.isPresent() && bound.get() <= MAX_JOIN_BOUND;
        if (leftKey == null || rightKey == null || !small) {
            return Optional.empty();
        }
        if (left instanceof JitJoinHandle || right instanceof JitJoinHandle) {
            return nestedJoin(session, left, right, leftKey, rightKey, leftAssignments, rightAssignments);
        }
        JitTableHandle l = joinSide(left);
        JitTableHandle r = joinSide(right);
        IcebergTables.Snapshot ls = l == null ? null : snapshot(l.base());
        IcebergTables.Snapshot rs = r == null ? null : snapshot(r.base());
        if (ls == null || rs == null || ls.deletes() || rs.deletes()) {
            return Optional.empty();
        }
        JitColumnHandle lk = joinColumn(leftKey, ls);
        JitColumnHandle rk = joinColumn(rightKey, rs);
        if (lk == null || rk == null || lk.kind() == Handles.DOUBLE || lk.kind() == Handles.PACKED_STRING
                || rk.kind() == Handles.DOUBLE || rk.kind() == Handles.PACKED_STRING) {
            return Optional.empty();
        }
        for (ColumnHandle h : leftAssignments.values()) {
            if (joinColumn(h, ls) == null) {
                return Optional.empty();
            }
        }
        for (ColumnHandle h : rightAssignments.values()) {
            if (joinColumn(h, rs) == null) {
                return Optional.empty();
            }
        }
        // The side with unique keys builds; the smaller is tried first.
        boolean leftBuilds;
        if (ls.rows() <= rs.rows() && unique(ls, lk)) {
            leftBuilds = true;
        } else if (unique(rs, rk)) {
            leftBuilds = false;
        } else if (ls.rows() > rs.rows() && unique(ls, lk)) {
            leftBuilds = true;
        } else {
            return Optional.empty();
        }
        // The probe side's strings come back packed: a column of longer values stays with Trino.
        Map<String, ColumnHandle> probeAssignments = leftBuilds ? rightAssignments : leftAssignments;
        IcebergTables.Snapshot probeSnapshot = leftBuilds ? rs : ls;
        for (ColumnHandle h : probeAssignments.values()) {
            JitColumnHandle column = joinColumn(h, probeSnapshot);
            if (column.kind() == Handles.PACKED_STRING && !fitsInKey(probeSnapshot, column)) {
                return Optional.empty();
            }
        }
        Map<ColumnHandle, ColumnHandle> leftColumns = renamed(session, l.base(), ls, leftBuilds ? JitJoinHandle.BUILD : JitJoinHandle.PROBE);
        Map<ColumnHandle, ColumnHandle> rightColumns = renamed(session, r.base(), rs, leftBuilds ? JitJoinHandle.PROBE : JitJoinHandle.BUILD);
        JitJoinHandle join = leftBuilds ? new JitJoinHandle(r, l, rk.name(), lk.name()) : new JitJoinHandle(l, r, lk.name(), rk.name());
        return Optional.of(new io.trino.spi.connector.JoinApplicationResult<>(join, leftColumns, rightColumns, false));
    }

    /**
     * A table joined with a join this connector answers: the join builds, when its key is unique
     * among its rows, and the table probes. The join's columns become this join's build columns.
     */
    private Optional<io.trino.spi.connector.JoinApplicationResult<ConnectorTableHandle>> nestedJoin(
            ConnectorSession session, ConnectorTableHandle left, ConnectorTableHandle right, ColumnHandle leftKey, ColumnHandle rightKey,
            Map<String, ColumnHandle> leftAssignments, Map<String, ColumnHandle> rightAssignments) {
        boolean leftNested = left instanceof JitJoinHandle;
        if (leftNested == (right instanceof JitJoinHandle)) {
            return Optional.empty();
        }
        JitJoinHandle nested = (JitJoinHandle) (leftNested ? left : right);
        JitTableHandle table = joinSide(leftNested ? right : left);
        IcebergTables.Snapshot snapshot = table == null ? null : snapshot(table.base());
        if (snapshot == null || snapshot.deletes()) {
            return Optional.empty();
        }
        JitColumnHandle tableKey = joinColumn(leftNested ? rightKey : leftKey, snapshot);
        if (tableKey == null || (tableKey.kind() != Handles.INT && tableKey.kind() != Handles.LONG)) {
            return Optional.empty();
        }
        if (!((leftNested ? leftKey : rightKey) instanceof JitColumnHandle nestedKey) || !nestedKey.fromTable()
                || (nestedKey.kind() != Handles.INT && nestedKey.kind() != Handles.LONG) || !uniqueInJoin(nested, nestedKey.name())) {
            return Optional.empty();
        }
        for (ColumnHandle h : (leftNested ? rightAssignments : leftAssignments).values()) {
            JitColumnHandle column = joinColumn(h, snapshot);
            if (column == null || (column.kind() == Handles.PACKED_STRING && !fitsInKey(snapshot, column))) {
                return Optional.empty();
            }
        }
        // The nested join's columns come back to the host and up again as the build: strings packed.
        for (ColumnHandle h : (leftNested ? leftAssignments : rightAssignments).values()) {
            if (!(h instanceof JitColumnHandle column) || !column.fromTable() || column.kind() < 0) {
                return Optional.empty();
            }
            if (column.kind() == Handles.PACKED_STRING) {
                Object[] leaf = leaf(nested, column.name());
                if (leaf == null || !fitsInKey((IcebergTables.Snapshot) leaf[0], (JitColumnHandle) leaf[1])) {
                    return Optional.empty();
                }
            }
        }
        Map<ColumnHandle, ColumnHandle> tableColumns = renamed(session, table.base(), snapshot, JitJoinHandle.PROBE);
        Map<ColumnHandle, ColumnHandle> nestedColumns = new HashMap<>();
        for (JitColumnHandle column : joinColumns(session, nested, "")) {
            nestedColumns.put(column, JitColumnHandle.base(JitJoinHandle.BUILD + column.name(), column.type(), column.fileIndex(), column.kind()));
        }
        JitJoinHandle join = new JitJoinHandle(table, nested, tableKey.name(), nestedKey.name());
        return Optional.of(new io.trino.spi.connector.JoinApplicationResult<>(join, leftNested ? nestedColumns : tableColumns,
                leftNested ? tableColumns : nestedColumns, false));
    }

    /** Whether a column of a join is unique among its rows: a column of its probe table unique there. */
    private boolean uniqueInJoin(JitJoinHandle join, String name) {
        if (!name.startsWith(JitJoinHandle.PROBE)) {
            return false;
        }
        Object[] leaf = leaf(join.probe(), name.substring(JitJoinHandle.PROBE.length()));
        return leaf != null && unique((IcebergTables.Snapshot) leaf[0], (JitColumnHandle) leaf[1]);
    }

    /** The table and column a join side's column reads: {snapshot, column}, or null. */
    private Object[] leaf(ConnectorTableHandle side, String name) {
        if (side instanceof JitJoinHandle join) {
            if (name.startsWith(JitJoinHandle.PROBE)) {
                return leaf(join.probe(), name.substring(JitJoinHandle.PROBE.length()));
            }
            if (name.startsWith(JitJoinHandle.BUILD)) {
                return leaf(join.build(), name.substring(JitJoinHandle.BUILD.length()));
            }
            return null;
        }
        IcebergTables.Snapshot snapshot = side instanceof JitTableHandle t ? snapshot(t.base()) : null;
        if (snapshot == null) {
            return null;
        }
        for (JitColumnHandle column : snapshot.columns()) {
            if (column.name().equals(name) && column.kind() >= 0) {
                return new Object[] {snapshot, column};
            }
        }
        return null;
    }

    /** A join side's columns as the join names them, each prefixed: all of each table's columns. */
    private List<JitColumnHandle> joinColumns(ConnectorSession session, ConnectorTableHandle side, String prefix) {
        List<JitColumnHandle> out = new ArrayList<>();
        if (side instanceof JitJoinHandle join) {
            out.addAll(joinColumns(session, join.probe(), prefix + JitJoinHandle.PROBE));
            out.addAll(joinColumns(session, join.build(), prefix + JitJoinHandle.BUILD));
            return out;
        }
        JitTableHandle table = (JitTableHandle) side;
        for (ColumnHandle h : renamed(session, table.base(), snapshot(table.base()), prefix).values()) {
            out.add((JitColumnHandle) h);
        }
        return out;
    }

    /** Rows of a join side that pass its predicates, as estimated; and of a join, its probe's scaled by its build's share. */
    private double estimatedRows(ConnectorSession session, ConnectorTableHandle side) {
        if (side instanceof JitJoinHandle join) {
            double buildRows = estimatedRows(session, join.build());
            double buildAll = allRows(session, join.build());
            double share = buildAll > 0 ? Math.min(1, buildRows / buildAll) : 1;
            return estimatedRows(session, join.probe()) * share;
        }
        JitTableHandle table = (JitTableHandle) side;
        io.trino.spi.statistics.TableStatistics stats = table.predicates().isEmpty()
                ? delegate.getTableStatistics(session, table.base())
                : filteredStatistics(session, table);
        return stats.getRowCount().isUnknown() ? Double.NaN : stats.getRowCount().getValue();
    }

    private double allRows(ConnectorSession session, ConnectorTableHandle side) {
        if (side instanceof JitJoinHandle join) {
            return allRows(session, join.probe());
        }
        io.trino.spi.statistics.TableStatistics stats = delegate.getTableStatistics(session, ((JitTableHandle) side).base());
        return stats.getRowCount().isUnknown() ? Double.NaN : stats.getRowCount().getValue();
    }

    /** A join side: a table the device reads whole, with this connector's predicates at most; else null. */
    private JitTableHandle joinSide(ConnectorTableHandle handle) {
        JitTableHandle jit = handle instanceof JitTableHandle j ? j
                : handle instanceof IcebergTableHandle ? new JitTableHandle(handle, List.of(), Map.of(), Optional.empty()) : null;
        if (jit == null || jit.aggregation().isPresent() || !(jit.base() instanceof IcebergTableHandle iceberg)
                || !iceberg.getEnforcedPredicate().isAll() || iceberg.getLimit().isPresent()) {
            return null;
        }
        return jit;
    }

    /** The column a join reads: a null-free base column the device holds; else null. */
    private static JitColumnHandle joinColumn(ColumnHandle handle, IcebergTables.Snapshot snapshot) {
        if (!(handle instanceof IcebergColumnHandle c) || !c.isBaseColumn() || !snapshot.nullFree(c.getName())) {
            return null;
        }
        for (JitColumnHandle column : snapshot.columns()) {
            if (column.name().equals(c.getName()) && column.kind() >= 0) {
                return column;
            }
        }
        return null;
    }

    /**
     * Every column of a join side as the join's: Trino maps all of a table's columns, hidden ones
     * included. One the device cannot read keeps kind -1; the scan never asks for it, since the
     * join was taken only when every column the scan reads is readable.
     */
    private Map<ColumnHandle, ColumnHandle> renamed(ConnectorSession session, ConnectorTableHandle base, IcebergTables.Snapshot snapshot, String side) {
        Map<ColumnHandle, ColumnHandle> out = new HashMap<>();
        for (ColumnHandle h : delegate.getColumnHandles(session, base).values()) {
            JitColumnHandle column = joinColumn(h, snapshot);
            if (column != null) {
                out.put(h, JitColumnHandle.base(side + column.name(), ((IcebergColumnHandle) h).getType(), column.fileIndex(), column.kind()));
            } else {
                Type type = delegate.getColumnMetadata(session, base, h).getType();
                out.put(h, JitColumnHandle.base(side + "?" + h, type, -1, -1));
            }
        }
        return out;
    }

    /** Whether a key column's values are all distinct. A failed check is a no. */
    private static boolean unique(IcebergTables.Snapshot snapshot, JitColumnHandle column) {
        return UNIQUE.computeIfAbsent(snapshot.metadataLocation() + "#" + column.name(), key -> {
            Map<String, Object> request = new HashMap<>();
            request.put("op", "unique");
            request.put("table", snapshot.metadataLocation());
            request.put("files", snapshot.files());
            request.put("rows", snapshot.rows());
            request.put("columns", List.of(new int[] {column.fileIndex(), column.kind()}));
            request.put("chars", 1L << 20);
            try {
                return (Boolean) EngineBridge.engine().apply(request).get("unique");
            } catch (RuntimeException e) {
                LOG.warn(e, "Join key %s stays with Trino: the device could not check its values", column.name());
                return false;
            }
        });
    }

    /**
     * Projections over a join: products of affine factors of DOUBLE columns and prefix LIKEs of
     * packed string columns become columns the device computes; any other expression is returned
     * for Trino to compute.
     */
    private Optional<ProjectionApplicationResult<ConnectorTableHandle>> joinProjection(
            JitJoinHandle join, List<ConnectorExpression> projections, Map<String, ColumnHandle> assignments) {
        List<ConnectorExpression> newProjections = new ArrayList<>();
        Map<String, Assignment> newAssignments = new LinkedHashMap<>();
        boolean pushed = false;
        int n = 0;
        // An expression projected twice is computed once.
        Map<String, JitColumnHandle> done = new HashMap<>();
        for (ConnectorExpression projection : projections) {
            String name = "jexpr$" + n++ + "$" + Integer.toHexString(projection.toString().hashCode());
            JitColumnHandle computed = done.get(projection.toString());
            if (computed != null) {
                newProjections.add(new Variable(computed.name(), computed.type()));
                continue;
            }
            if (!(projection instanceof Variable)) {
                List<Factor> factors = factors(projection, assignments,
                        h -> h instanceof JitColumnHandle c && c.fromTable() && c.type() instanceof DoubleType ? c.name() : null);
                if (factors != null && factors.size() <= FACTORS && projection.getType() instanceof DoubleType) {
                    computed = new JitColumnHandle(name, DoubleType.DOUBLE, -1, Handles.DOUBLE, Optional.of(new JitExpression(
                            factors.stream().map(Factor::name).toList(), factors.stream().map(Factor::a).toList(),
                            factors.stream().map(Factor::b).toList(), List.of())), Optional.empty());
                } else if (test(projection, assignments) instanceof Object[] test && test[1] != null) {
                    JitColumnHandle c = (JitColumnHandle) test[0];
                    List<JitPredicate> bounds = rangeBounds(c.name(), ((io.trino.spi.predicate.ValueSet) test[1]).getRanges().getOrderedRanges(),
                            c.type() instanceof VarcharType, 0);
                    if (bounds != null) {
                        computed = new JitColumnHandle(name, io.trino.spi.type.BooleanType.BOOLEAN, -1, -1,
                                Optional.of(new JitExpression(List.of(), List.of(), List.of(), bounds)), Optional.empty());
                    }
                } else if (projection instanceof Call like && like.getFunctionName().equals(LIKE_FUNCTION_NAME) && like.getArguments().size() == 2
                        && like.getArguments().get(0) instanceof Variable v && assignments.get(v.getName()) instanceof JitColumnHandle c
                        && c.fromTable() && c.kind() == Handles.PACKED_STRING && like.getArguments().get(1) instanceof Constant k
                        && k.getValue() instanceof io.airlift.slice.Slice pattern) {
                    List<JitPredicate> bounds = prefixBounds(c.name(), pattern.getBytes(), 0);
                    if (bounds != null) {
                        computed = new JitColumnHandle(name, io.trino.spi.type.BooleanType.BOOLEAN, -1, -1,
                                Optional.of(new JitExpression(List.of(), List.of(), List.of(), bounds)), Optional.empty());
                    }
                }
            }
            if (computed != null) {
                done.put(projection.toString(), computed);
                newAssignments.put(name, new Assignment(name, computed, computed.type()));
                newProjections.add(new Variable(name, computed.type()));
                pushed = true;
                continue;
            }
            // Trino computes it, over the join's columns.
            java.util.Set<String> used = new java.util.LinkedHashSet<>();
            variables(projection, used);
            for (String v : used) {
                ColumnHandle column = assignments.get(v);
                newAssignments.putIfAbsent(v, new Assignment(v, column, ((JitColumnHandle) column).type()));
            }
            newProjections.add(projection);
        }
        if (!pushed) {
            return Optional.empty();
        }
        return Optional.of(new ProjectionApplicationResult<>(join, newProjections, new ArrayList<>(newAssignments.values()), false));
    }

    /**
     * A test of one join column against constants -- comparisons, {@code IN}, and their {@code AND},
     * {@code OR} and {@code NOT} -- as {column, the values that pass}; else null. The column is
     * null free, so a test is true or false.
     */
    private static Object[] test(ConnectorExpression e, Map<String, ColumnHandle> assignments) {
        if (!(e instanceof Call call)) {
            return null;
        }
        FunctionName fn = call.getFunctionName();
        List<ConnectorExpression> args = call.getArguments();
        if (fn.equals(io.trino.spi.expression.StandardFunctions.AND_FUNCTION_NAME) || fn.equals(io.trino.spi.expression.StandardFunctions.OR_FUNCTION_NAME)) {
            Object[] result = null;
            for (ConnectorExpression arg : args) {
                Object[] t = test(arg, assignments);
                if (t == null || (result != null && !result[0].equals(t[0]))) {
                    return null;
                }
                io.trino.spi.predicate.ValueSet values = (io.trino.spi.predicate.ValueSet) t[1];
                result = result == null ? t : new Object[] {t[0], fn.equals(io.trino.spi.expression.StandardFunctions.AND_FUNCTION_NAME)
                        ? ((io.trino.spi.predicate.ValueSet) result[1]).intersect(values)
                        : ((io.trino.spi.predicate.ValueSet) result[1]).union(values)};
            }
            return result;
        }
        if (fn.equals(io.trino.spi.expression.StandardFunctions.NOT_FUNCTION_NAME) && args.size() == 1) {
            Object[] t = test(args.get(0), assignments);
            return t == null ? null : new Object[] {t[0], ((io.trino.spi.predicate.ValueSet) t[1]).complement()};
        }
        if (args.isEmpty() || !(args.get(0) instanceof Variable v) || !(assignments.get(v.getName()) instanceof JitColumnHandle c)
                || !c.fromTable() || c.kind() < 0) {
            return null;
        }
        Type type = c.type();
        if (fn.equals(io.trino.spi.expression.StandardFunctions.IN_PREDICATE_FUNCTION_NAME) && args.size() == 2 && args.get(1) instanceof Call array) {
            List<Range> ranges = new ArrayList<>();
            for (ConnectorExpression element : array.getArguments()) {
                if (!(element instanceof Constant k) || k.getValue() == null || !k.getType().equals(type)) {
                    return null;
                }
                ranges.add(Range.equal(type, k.getValue()));
            }
            return ranges.isEmpty() ? null : new Object[] {c, io.trino.spi.predicate.ValueSet.ofRanges(ranges)};
        }
        if (args.size() != 2 || !(args.get(1) instanceof Constant k) || k.getValue() == null || !k.getType().equals(type)) {
            return null;
        }
        Object value = k.getValue();
        io.trino.spi.predicate.ValueSet values;
        if (fn.equals(io.trino.spi.expression.StandardFunctions.NOT_EQUAL_OPERATOR_FUNCTION_NAME)) {
            values = io.trino.spi.predicate.ValueSet.ofRanges(Range.equal(type, value)).complement();
        } else {
            int op = comparison(fn);
            if (op < 0) {
                return null;
            }
            Range range = switch (op) {
                case EQ -> Range.equal(type, value);
                case LT -> Range.lessThan(type, value);
                case LE -> Range.lessThanOrEqual(type, value);
                case GT -> Range.greaterThan(type, value);
                default -> Range.greaterThanOrEqual(type, value);
            };
            values = io.trino.spi.predicate.ValueSet.ofRanges(range);
        }
        return new Object[] {c, values};
    }

    private static void variables(ConnectorExpression e, java.util.Set<String> out) {
        if (e instanceof Variable v) {
            out.add(v.getName());
            return;
        }
        for (ConnectorExpression child : e.getChildren()) {
            variables(child, out);
        }
    }

    /** The groups one device chunk holds: the engine's DeviceTable.MAX_GROUPS, which this class loader cannot see. */
    static final int DEVICE_GROUPS = 1 << 16;

    /**
     * Whether a grouping fits the device: the product of the group keys' distinct-value estimates, from the
     * table's statistics (Trino's Iceberg connector keeps NDV sketches), within half the groups a chunk holds.
     * Half, because the estimates are sketches and a chunk's groups are not the table's; unknown estimates
     * count as too many. Without this, TPC-H q04, q15, q17, q18, q20 and q22 (grouped by order, part,
     * supplier or customer keys, up to 1.75M groups at SF10) failed with "N groups in a chunk, beyond 65536"
     * instead of running on Trino's own operators.
     */
    private boolean fewGroups(ConnectorSession session, ConnectorTableHandle base, List<ColumnHandle> keys) {
        io.trino.spi.statistics.TableStatistics stats = delegate.getTableStatistics(session, base);
        double groups = 1;
        for (ColumnHandle key : keys) {
            io.trino.spi.statistics.ColumnStatistics column = stats.getColumnStatistics().get(key);
            if (column == null || column.getDistinctValuesCount().isUnknown()) {
                LOG.debug("Aggregation stays with Trino: no distinct-value estimate for %s", key);
                return false;
            }
            groups *= Math.max(1, column.getDistinctValuesCount().getValue());
        }
        if (groups > DEVICE_GROUPS / 2) {
            LOG.debug("Aggregation stays with Trino: about %.0f groups, beyond the device's %d", groups, DEVICE_GROUPS);
            return false;
        }
        return true;
    }

    private Optional<AggregationApplicationResult<ConnectorTableHandle>> applyAggregation(
            ConnectorSession session,
            ConnectorTableHandle handle,
            List<AggregateFunction> aggregates,
            Map<String, ColumnHandle> assignments,
            List<List<ColumnHandle>> groupingSets) {
        if (handle instanceof JitJoinHandle) {
            return Optional.empty();
        }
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
        if (!groupBy.isEmpty() && !fewGroups(session, base, groupingSets.get(0))) {
            return Optional.empty();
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
                boolean extreme = fn.equals("min") || fn.equals("max");
                if (!value && !fn.equals("count") && !(extreme && exactAsDouble(c, snapshot))) {
                    return Optional.empty();
                }
                argument = Optional.of(c);
            }
            Type output = f.getOutputType();
            boolean ok = switch (fn) {
                case "sum", "avg" -> argument.isPresent() && output instanceof DoubleType;
                case "min", "max" -> argument.isPresent() && output.equals(argument.get().type());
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
