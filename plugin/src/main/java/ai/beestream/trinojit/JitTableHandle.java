package ai.beestream.trinojit;

import io.trino.spi.connector.ConnectorTableHandle;

import java.util.List;
import java.util.Optional;

public record JitTableHandle(
        String schema,
        String table,
        String metadataLocation,
        List<JitPredicate> predicates,
        Optional<JitAggregation> aggregation)
        implements ConnectorTableHandle {}
