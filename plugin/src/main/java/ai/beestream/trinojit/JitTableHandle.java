package ai.beestream.trinojit;

import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.connector.ConnectorTableHandle;

import java.util.List;
import java.util.Map;
import java.util.Optional;

/**
 * The Iceberg connector's table handle ({@code base}) with what this connector took over from the
 * plan: predicates it enforces itself, the Iceberg columns those predicates and pushed-down
 * expressions read ({@code sources}, by name), and an aggregation the device answers.
 *
 * <p>Without an aggregation the scan stays Iceberg's, and this connector filters its pages.
 */
public record JitTableHandle(
        ConnectorTableHandle base,
        List<JitPredicate> predicates,
        Map<String, ColumnHandle> sources,
        Optional<JitAggregation> aggregation)
        implements ConnectorTableHandle {

    static ConnectorTableHandle base(ConnectorTableHandle handle) {
        return handle instanceof JitTableHandle jit ? jit.base() : handle;
    }
}
