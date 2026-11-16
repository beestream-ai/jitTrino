package ai.beestream.trinojit;

import io.trino.spi.connector.ConnectorSplit;

/** The table's aggregation ({@code file} empty), or a scan of one of its data files. */
public record JitSplit(String table, String file) implements ConnectorSplit {}
