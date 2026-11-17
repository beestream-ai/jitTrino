package ai.beestream.trinojit;

import io.trino.spi.TrinoException;
import io.trino.spi.connector.SchemaTableName;
import io.trino.spi.type.BigintType;
import io.trino.spi.type.DateType;
import io.trino.spi.type.DoubleType;
import io.trino.spi.type.IntegerType;
import io.trino.spi.type.Type;
import io.trino.spi.type.VarcharType;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.Files;
import org.apache.iceberg.StaticTableOperations;
import org.apache.iceberg.Table;
import org.apache.iceberg.BaseTable;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.io.InputFile;
import org.apache.iceberg.io.OutputFile;
import org.apache.iceberg.types.Types;

import java.io.File;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import static io.trino.spi.StandardErrorCode.NOT_SUPPORTED;

/**
 * Iceberg tables as Trino's file metastore records them (warehouse/schema/table/.trinoSchema): the
 * schema's columns and the current snapshot's data files. Local files only.
 */
final class IcebergTables {

    /** A table's columns and files at its current snapshot. */
    record Snapshot(
            String metadataLocation,
            long snapshotId,
            boolean deletes,
            List<JitColumnHandle> columns,
            List<String> files,
            long rows,
            Map<String, Long> nullCounts,
            Map<String, double[]> ranges) {

        /** The column's smallest and largest value over all files, from the manifests; null when unknown. */
        double[] range(String column) {
            return ranges.get(column);
        }

        /** Whether the column holds no nulls in any file, as the manifests count them. */
        boolean nullFree(String column) {
            Long n = nullCounts.get(column);
            return n != null && n == 0;
        }
    }

    private static final Pattern METADATA = Pattern.compile("\"metadata_location\"\\s*:\\s*\"([^\"]+)\"");

    private final Path warehouse;
    private final FileIO io = new LocalIO();
    private final Map<String, Snapshot> snapshots = new ConcurrentHashMap<>();

    IcebergTables(Path warehouse) {
        this.warehouse = warehouse;
    }

    List<String> schemas() {
        File[] dirs = warehouse.toFile().listFiles(File::isDirectory);
        List<String> schemas = new ArrayList<>();
        for (File dir : dirs == null ? new File[0] : dirs) {
            if (!dir.getName().startsWith(".")) {
                schemas.add(dir.getName());
            }
        }
        return schemas;
    }

    List<SchemaTableName> tables(String schema) {
        List<SchemaTableName> tables = new ArrayList<>();
        File[] dirs = warehouse.resolve(schema).toFile().listFiles(f -> new File(f, ".trinoSchema").isFile());
        for (File dir : dirs == null ? new File[0] : dirs) {
            tables.add(new SchemaTableName(schema, dir.getName()));
        }
        return tables;
    }

    /** The table's current metadata location, or null when there is no such table. */
    String metadataLocation(SchemaTableName name) {
        Path marker = warehouse.resolve(name.getSchemaName()).resolve(name.getTableName()).resolve(".trinoSchema");
        if (!marker.toFile().isFile()) {
            return null;
        }
        try {
            Matcher m = METADATA.matcher(java.nio.file.Files.readString(marker));
            return m.find() ? m.group(1) : null;
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    /** The table's current snapshot, or null when the warehouse has no such table. */
    Snapshot current(SchemaTableName name) {
        String location = metadataLocation(name);
        return location == null ? null : snapshot(location);
    }

    Snapshot snapshot(String metadataLocation) {
        return snapshots.computeIfAbsent(metadataLocation, this::load);
    }

    private Snapshot load(String metadataLocation) {
        Table table = new BaseTable(new StaticTableOperations(metadataLocation, io), metadataLocation);
        List<JitColumnHandle> columns = new ArrayList<>();
        List<Types.NestedField> fields = table.schema().columns();
        for (int i = 0; i < fields.size(); i++) {
            Types.NestedField field = fields.get(i);
            columns.add(column(field, i));
        }
        List<String> files = new ArrayList<>();
        boolean deletes = false;
        long rows = 0;
        Map<Integer, Long> nulls = new ConcurrentHashMap<>();
        // Per numeric or date column: min and max over the files; NaN once a file has no bound.
        Map<Integer, double[]> bounds = new java.util.HashMap<>();
        try (CloseableIterable<FileScanTask> tasks = table.newScan().includeColumnStats().planFiles()) {
            for (FileScanTask task : tasks) {
                if (!task.deletes().isEmpty()) {
                    // The device reads data files only: such a table stays with the Iceberg connector.
                    deletes = true;
                }
                DataFile file = task.file();
                files.add(local(file.location()));
                rows += file.recordCount();
                // A column a file has no count for is not known to be null free.
                for (Types.NestedField field : fields) {
                    Long n = file.nullValueCounts() == null ? null : file.nullValueCounts().get(field.fieldId());
                    nulls.merge(field.fieldId(), n == null ? Long.MAX_VALUE / 4 : n, Long::sum);
                    if (field.type().isPrimitiveType() && field.type().typeId() != org.apache.iceberg.types.Type.TypeID.STRING) {
                        double low = bound(field, file.lowerBounds());
                        double high = bound(field, file.upperBounds());
                        double[] b = bounds.computeIfAbsent(field.fieldId(), id -> new double[] {Double.POSITIVE_INFINITY, Double.NEGATIVE_INFINITY});
                        b[0] = Double.isNaN(low) || Double.isNaN(b[0]) ? Double.NaN : Math.min(b[0], low);
                        b[1] = Double.isNaN(high) || Double.isNaN(b[1]) ? Double.NaN : Math.max(b[1], high);
                    }
                }
            }
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        Map<String, Long> byName = new java.util.HashMap<>();
        Map<String, double[]> ranges = new java.util.HashMap<>();
        for (Types.NestedField field : fields) {
            byName.put(field.name(), nulls.getOrDefault(field.fieldId(), 0L));
            double[] b = bounds.get(field.fieldId());
            if (b != null && !Double.isNaN(b[0]) && !Double.isNaN(b[1]) && b[0] <= b[1]) {
                ranges.put(field.name(), b);
            }
        }
        long snapshotId = table.currentSnapshot() == null ? -1 : table.currentSnapshot().snapshotId();
        return new Snapshot(metadataLocation, snapshotId, deletes, columns, files, rows, byName, ranges);
    }

    /** A file's bound of a numeric or date column as a double (a date in days); NaN when it has none. */
    private static double bound(Types.NestedField field, Map<Integer, java.nio.ByteBuffer> bounds) {
        java.nio.ByteBuffer buffer = bounds == null ? null : bounds.get(field.fieldId());
        if (buffer == null) {
            return Double.NaN;
        }
        Object value = org.apache.iceberg.types.Conversions.fromByteBuffer(field.type(), buffer);
        return value instanceof Number n ? n.doubleValue() : Double.NaN;
    }

    private static JitColumnHandle column(Types.NestedField field, int index) {
        Type type;
        int kind;
        switch (field.type().typeId()) {
            case INTEGER -> {
                type = IntegerType.INTEGER;
                kind = Handles.INT;
            }
            case DATE -> {
                type = DateType.DATE;
                kind = Handles.INT;
            }
            case LONG -> {
                type = BigintType.BIGINT;
                kind = Handles.LONG;
            }
            case DOUBLE -> {
                type = DoubleType.DOUBLE;
                kind = Handles.DOUBLE;
            }
            case STRING -> {
                type = VarcharType.VARCHAR;
                kind = Handles.PACKED_STRING;
            }
            default -> {
                type = VarcharType.VARCHAR;
                kind = -1; // listed, but never pushed down or read
            }
        }
        return JitColumnHandle.base(field.name(), type, index, kind);
    }

    String local(String location) {
        if (location.startsWith("local:///")) {
            return warehouse.resolve(location.substring("local:///".length())).toString();
        }
        if (location.startsWith("file:")) {
            return Path.of(java.net.URI.create(location)).toString();
        }
        return location;
    }

    /** Local files, with Trino's local:/// scheme rooted at the warehouse. */
    private final class LocalIO implements FileIO {
        @Override
        public InputFile newInputFile(String path) {
            return Files.localInput(new File(local(path)));
        }

        @Override
        public OutputFile newOutputFile(String path) {
            throw new UnsupportedOperationException("read only");
        }

        @Override
        public void deleteFile(String path) {
            throw new UnsupportedOperationException("read only");
        }
    }
}
