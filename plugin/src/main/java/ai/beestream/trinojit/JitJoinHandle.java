package ai.beestream.trinojit;

import io.trino.spi.connector.ConnectorTableHandle;

/**
 * An inner join of a table with a table or another join, on one integer key, answered on the device:
 * {@code probe}'s rows that pass its predicates, each with {@code build}'s row of the same key when
 * that row passes its own. {@code build}'s keys are unique. {@code build} is a {@link JitTableHandle}
 * or a {@link JitJoinHandle} whose key is unique among its rows (a column of its probe table that is
 * unique there). The join's columns are this connector's, named by side: {@link #PROBE} or {@link
 * #BUILD} and the side's column name, which for a join side is itself prefixed.
 */
public record JitJoinHandle(JitTableHandle probe, ConnectorTableHandle build, String probeKey, String buildKey) implements ConnectorTableHandle {

    static final String PROBE = "p:";
    static final String BUILD = "b:";
}
