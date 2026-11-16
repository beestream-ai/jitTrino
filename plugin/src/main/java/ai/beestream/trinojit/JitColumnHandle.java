package ai.beestream.trinojit;

import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.type.Type;

import java.util.List;
import java.util.Optional;

/**
 * A column: a table column, a value expression pushed down by projection ({@code expression}), or an
 * aggregate pushed down by aggregation ({@code aggregate}). Few components on purpose: Jackson's
 * Blackbird optimizes many-argument creators with classes a plugin class loader cannot see.
 */
public record JitColumnHandle(
        String name,
        Type type,
        int fileIndex,
        int kind,
        Optional<JitExpression> expression,
        Optional<JitAggregate> aggregate)
        implements ColumnHandle {

    static JitColumnHandle base(String name, Type type, int fileIndex, int kind) {
        return new JitColumnHandle(name, type, fileIndex, kind, Optional.empty(), Optional.empty());
    }

    boolean fromTable() {
        return expression.isEmpty() && aggregate.isEmpty();
    }

    List<String> factorColumns() {
        return expression.orElseThrow().columns();
    }

    List<Double> factorA() {
        return expression.orElseThrow().a();
    }

    List<Double> factorB() {
        return expression.orElseThrow().b();
    }

    String function() {
        return aggregate.map(JitAggregate::function).orElse("");
    }

    Optional<JitColumnHandle> argument() {
        return aggregate.flatMap(JitAggregate::argument);
    }
}
