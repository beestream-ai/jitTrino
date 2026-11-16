package ai.beestream.trinojit;

import io.trino.spi.connector.ConnectorSplit;

public record JitSplit(String table) implements ConnectorSplit {}
