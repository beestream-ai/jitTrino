package ai.beestream.trinojit;

import io.trino.spi.connector.ConnectorTableHandle;

/**
 * An inner join of two tables on one integer key, answered on the device: {@code probe}'s rows that
 * pass its predicates, each with {@code build}'s row of the same key when that row passes its own.
 * {@code build}'s keys are unique. The join's columns are this connector's, named by side: {@link
 * #PROBE} or {@link #BUILD} and the table's column name.
 */
public record JitJoinHandle(JitTableHandle probe, JitTableHandle build, String probeKey, String buildKey) implements ConnectorTableHandle {

    static final String PROBE = "p:";
    static final String BUILD = "b:";
}
