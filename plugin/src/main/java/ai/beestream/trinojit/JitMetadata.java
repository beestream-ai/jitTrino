package ai.beestream.trinojit;

import io.trino.spi.connector.AggregateFunction;
import io.trino.spi.connector.AggregationApplicationResult;
import io.trino.spi.connector.Assignment;
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.connector.ColumnMetadata;
import io.trino.spi.connector.ConnectorMetadata;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.connector.ConnectorTableHandle;
import io.trino.spi.connector.ConnectorTableMetadata;
import io.trino.spi.connector.ConnectorTableVersion;
import io.trino.spi.connector.Constraint;
import io.trino.spi.connector.ConstraintApplicationResult;
import io.trino.spi.connector.ProjectionApplicationResult;
import io.trino.spi.connector.SchemaTableName;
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

import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static io.trino.spi.expression.StandardFunctions.ADD_FUNCTION_NAME;
import static io.trino.spi.expression.StandardFunctions.CAST_FUNCTION_NAME;
import static io.trino.spi.expression.StandardFunctions.MULTIPLY_FUNCTION_NAME;
import static io.trino.spi.expression.StandardFunctions.NEGATE_FUNCTION_NAME;
import static io.trino.spi.expression.StandardFunctions.SUBTRACT_FUNCTION_NAME;

/**
 * Tables and columns from the Iceberg catalog, and the pushdown of filters (single ranges over
 * null-free numeric and date columns), value expressions (products of up to four affine factors)
 * and aggregations ({@code sum}, {@code count}, {@code avg}, grouped by up to four columns).
 * Anything else is declined, and Trino keeps it.
 */
final class JitMetadata implements ConnectorMetadata {

    static final int FACTORS = 4;

    // engine predicate operators
    static final int EQ = 0;
    static final int LT = 2;
    static final int LE = 3;
    static final int GT = 4;
    static final int GE = 5;

    private final IcebergTables tables;

    JitMetadata(IcebergTables tables) {
        this.tables = tables;
    }

    @Override
    public List<String> listSchemaNames(ConnectorSession session) {
        return tables.schemas();
    }

    @Override
    public List<SchemaTableName> listTables(ConnectorSession session, Optional<String> schema) {
        List<SchemaTableName> names = new ArrayList<>();
        for (String s : schema.map(List::of).orElseGet(tables::schemas)) {
            names.addAll(tables.tables(s));
        }
        return names;
    }

    @Override
    public ConnectorTableHandle getTableHandle(
            ConnectorSession session,
            SchemaTableName name,
            Optional<ConnectorTableVersion> startVersion,
            Optional<ConnectorTableVersion> endVersion) {
        if (startVersion.isPresent() || endVersion.isPresent()) {
            return null;
        }
        String location = tables.metadataLocation(name);
        if (location == null) {
            return null;
        }
        return new JitTableHandle(name.getSchemaName(), name.getTableName(), location, List.of(), Optional.empty());
    }

    @Override
    public ConnectorTableMetadata getTableMetadata(ConnectorSession session, ConnectorTableHandle handle) {
        JitTableHandle table = (JitTableHandle) handle;
        List<ColumnMetadata> columns = new ArrayList<>();
        for (JitColumnHandle c : snapshot(table).columns()) {
            columns.add(new ColumnMetadata(c.name(), c.type()));
        }
        return new ConnectorTableMetadata(new SchemaTableName(table.schema(), table.table()), columns);
    }

    @Override
    public Map<String, ColumnHandle> getColumnHandles(ConnectorSession session, ConnectorTableHandle handle) {
        Map<String, ColumnHandle> handles = new LinkedHashMap<>();
        for (JitColumnHandle c : snapshot((JitTableHandle) handle).columns()) {
            handles.put(c.name(), c);
        }
        return handles;
    }

    @Override
    public ColumnMetadata getColumnMetadata(ConnectorSession session, ConnectorTableHandle table, ColumnHandle column) {
        JitColumnHandle c = (JitColumnHandle) column;
        return new ColumnMetadata(c.name(), c.type());
    }

    private IcebergTables.Snapshot snapshot(JitTableHandle table) {
        return tables.snapshot(table.metadataLocation());
    }

    @Override
    public Optional<ConstraintApplicationResult<ConnectorTableHandle>> applyFilter(
            ConnectorSession session, ConnectorTableHandle handle, Constraint constraint) {
        JitTableHandle table = (JitTableHandle) handle;
        if (table.aggregation().isPresent() || constraint.getSummary().getDomains().isEmpty()) {
            return Optional.empty();
        }
        IcebergTables.Snapshot snapshot = snapshot(table);
        List<JitPredicate> predicates = new ArrayList<>(table.predicates());
        Map<ColumnHandle, Domain> remaining = new HashMap<>();
        boolean accepted = false;
        for (Map.Entry<ColumnHandle, Domain> entry : constraint.getSummary().getDomains().get().entrySet()) {
            JitColumnHandle column = (JitColumnHandle) entry.getKey();
            List<JitPredicate> translated = predicates(column, entry.getValue(), snapshot);
            if (translated == null) {
                remaining.put(column, entry.getValue());
            } else {
                predicates.addAll(translated);
                accepted = true;
            }
        }
        if (!accepted) {
            return Optional.empty();
        }
        return Optional.of(
                new ConstraintApplicationResult<>(
                        new JitTableHandle(table.schema(), table.table(), table.metadataLocation(), predicates, Optional.empty()),
                        TupleDomain.withColumnDomains(remaining),
                        constraint.getExpression(),
                        false));
    }

    /** A domain as predicates: one range over a null-free numeric or date column; else null. */
    private static List<JitPredicate> predicates(JitColumnHandle column, Domain domain, IcebergTables.Snapshot snapshot) {
        if (!column.fromTable() || !snapshot.nullFree(column.name())) {
            return null;
        }
        Type type = column.type();
        if (!(type instanceof DoubleType || type instanceof BigintType || type instanceof IntegerType || type instanceof DateType)) {
            return null;
        }
        if (domain.isNone() || domain.getValues().isAll()) {
            return null;
        }
        List<Range> ranges = domain.getValues().getRanges().getOrderedRanges();
        if (ranges.size() != 1) {
            return null;
        }
        Range range = ranges.get(0);
        List<JitPredicate> out = new ArrayList<>();
        if (range.isSingleValue()) {
            out.add(new JitPredicate(column.name(), EQ, number(range.getSingleValue())));
            return out;
        }
        if (!range.isLowUnbounded()) {
            out.add(new JitPredicate(column.name(), range.isLowInclusive() ? GE : GT, number(range.getLowBoundedValue())));
        }
        if (!range.isHighUnbounded()) {
            out.add(new JitPredicate(column.name(), range.isHighInclusive() ? LE : LT, number(range.getHighBoundedValue())));
        }
        return out;
    }

    private static double number(Object value) {
        return value instanceof Double d ? d : ((Number) value).doubleValue();
    }

    @Override
    public Optional<ProjectionApplicationResult<ConnectorTableHandle>> applyProjection(
            ConnectorSession session,
            ConnectorTableHandle handle,
            List<ConnectorExpression> projections,
            Map<String, ColumnHandle> assignments) {
        JitTableHandle table = (JitTableHandle) handle;
        if (table.aggregation().isPresent()) {
            return Optional.empty();
        }
        List<ConnectorExpression> newProjections = new ArrayList<>();
        List<Assignment> newAssignments = new ArrayList<>();
        Map<String, JitColumnHandle> seen = new LinkedHashMap<>();
        boolean pushedExpression = false;
        int n = 0;
        for (ConnectorExpression projection : projections) {
            if (projection instanceof Variable v) {
                JitColumnHandle column = (JitColumnHandle) assignments.get(v.getName());
                seen.putIfAbsent(v.getName(), column);
                newProjections.add(v);
                continue;
            }
            List<Factor> factors = factors(projection, assignments);
            if (factors == null || factors.size() > FACTORS || !(projection.getType() instanceof DoubleType)) {
                return Optional.empty();
            }
            List<String> cols = new ArrayList<>();
            List<Double> a = new ArrayList<>();
            List<Double> b = new ArrayList<>();
            for (Factor f : factors) {
                cols.add(f.column());
                a.add(f.a());
                b.add(f.b());
            }
            String name = "expr$" + n++ + "$" + Integer.toHexString(projection.toString().hashCode());
            JitColumnHandle expr =
                    new JitColumnHandle(name, DoubleType.DOUBLE, -1, Handles.DOUBLE, Optional.of(new JitExpression(cols, a, b)), Optional.empty());
            seen.put(name, expr);
            newProjections.add(new Variable(name, DoubleType.DOUBLE));
            pushedExpression = true;
        }
        if (!pushedExpression) {
            return Optional.empty();
        }
        for (Map.Entry<String, JitColumnHandle> e : seen.entrySet()) {
            newAssignments.add(new Assignment(e.getKey(), e.getValue(), e.getValue().type()));
        }
        return Optional.of(new ProjectionApplicationResult<>(table, newProjections, newAssignments, false));
    }

    /** One factor {@code a * column + b}; column null for the constant 1. */
    record Factor(String column, double a, double b) {}

    /** The expression as a product of affine factors over null-free DOUBLE columns, or null. */
    private List<Factor> factors(ConnectorExpression e, Map<String, ColumnHandle> assignments) {
        if (e instanceof Constant c && c.getValue() instanceof Number num && c.getType() instanceof DoubleType) {
            return List.of(new Factor(null, 0, num.doubleValue()));
        }
        if (e instanceof Variable v) {
            ColumnHandle handle = assignments.get(v.getName());
            if (handle instanceof JitColumnHandle column && column.fromTable() && column.type() instanceof DoubleType) {
                return List.of(new Factor(column.name(), 1, 0));
            }
            return null;
        }
        if (!(e instanceof Call call)) {
            return null;
        }
        FunctionName fn = call.getFunctionName();
        List<ConnectorExpression> args = call.getArguments();
        if (fn.equals(MULTIPLY_FUNCTION_NAME)) {
            List<Factor> left = factors(args.get(0), assignments);
            List<Factor> right = factors(args.get(1), assignments);
            if (left == null || right == null) {
                return null;
            }
            List<Factor> all = new ArrayList<>(left);
            all.addAll(right);
            return all;
        }
        if (fn.equals(ADD_FUNCTION_NAME) || fn.equals(SUBTRACT_FUNCTION_NAME)) {
            Factor left = affine(args.get(0), assignments);
            Factor right = affine(args.get(1), assignments);
            if (left == null || right == null || (left.column() != null && right.column() != null)) {
                return null;
            }
            double sign = fn.equals(ADD_FUNCTION_NAME) ? 1 : -1;
            String column = left.column() != null ? left.column() : right.column();
            double a = left.a() + sign * right.a();
            return List.of(new Factor(column, a, left.b() + sign * right.b()));
        }
        if (fn.equals(NEGATE_FUNCTION_NAME)) {
            Factor inner = affine(args.get(0), assignments);
            return inner == null ? null : List.of(new Factor(inner.column(), -inner.a(), -inner.b()));
        }
        if (fn.equals(CAST_FUNCTION_NAME) && args.get(0).getType() instanceof DoubleType) {
            return factors(args.get(0), assignments);
        }
        if (fn.equals(CAST_FUNCTION_NAME) && args.get(0) instanceof Constant c && c.getValue() instanceof Long l
                && e.getType() instanceof DoubleType) {
            return List.of(new Factor(null, 0, l.doubleValue()));
        }
        return null;
    }

    /** The expression as one affine factor ({@code a*x+b} or a constant), or null. */
    private Factor affine(ConnectorExpression e, Map<String, ColumnHandle> assignments) {
        List<Factor> f = factors(e, assignments);
        if (f == null || f.size() != 1) {
            return null;
        }
        Factor one = f.get(0);
        // A constant factor (column null) of a + b: a constant a+b, with no slope.
        return one.column() == null ? new Factor(null, 0, one.a() + one.b()) : one;
    }

    @Override
    public Optional<AggregationApplicationResult<ConnectorTableHandle>> applyAggregation(
            ConnectorSession session,
            ConnectorTableHandle handle,
            List<AggregateFunction> aggregates,
            Map<String, ColumnHandle> assignments,
            List<List<ColumnHandle>> groupingSets) {
        JitTableHandle table = (JitTableHandle) handle;
        if (table.aggregation().isPresent() || groupingSets.size() != 1 || groupingSets.get(0).size() > 4) {
            return Optional.empty();
        }
        IcebergTables.Snapshot snapshot = snapshot(table);
        List<JitColumnHandle> groupBy = new ArrayList<>();
        for (ColumnHandle h : groupingSets.get(0)) {
            JitColumnHandle c = (JitColumnHandle) h;
            if (!c.fromTable() || c.kind() == Handles.DOUBLE || c.kind() < 0 || !snapshot.nullFree(c.name())) {
                return Optional.empty();
            }
            groupBy.add(c);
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
                JitColumnHandle c = (JitColumnHandle) assignments.get(v.getName());
                boolean value = c.type() instanceof DoubleType && (!c.fromTable() || snapshot.nullFree(c.name()));
                boolean counted = fn.equals("count") && (!c.fromTable() || snapshot.nullFree(c.name()));
                if (!value && !counted) {
                    return Optional.empty();
                }
                argument = Optional.of(c);
            }
            Type output = f.getOutputType();
            boolean ok =
                    switch (fn) {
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
        Map<ColumnHandle, ColumnHandle> grouping = new HashMap<>();
        for (JitColumnHandle c : groupBy) {
            grouping.put(c, c);
        }
        JitTableHandle aggregated =
                new JitTableHandle(table.schema(), table.table(), table.metadataLocation(), table.predicates(),
                        Optional.of(new JitAggregation(groupBy, outputs)));
        return Optional.of(new AggregationApplicationResult<>(aggregated, projections, newAssignments, grouping, false));
    }
}
