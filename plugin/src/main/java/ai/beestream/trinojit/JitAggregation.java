package ai.beestream.trinojit;

import java.util.List;

public record JitAggregation(List<JitColumnHandle> groupBy, List<JitColumnHandle> aggregates) {}
