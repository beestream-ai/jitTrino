package ai.beestream.trinojit;

import java.util.List;

/**
 * A product of factors {@code a[i] * columns[i] + b[i]} (a null column is the constant 1), or, when
 * {@code test} has bounds, whether a value passes them: one clause, as {@link JitPredicate} defines
 * one, giving a BOOLEAN.
 */
public record JitExpression(List<String> columns, List<Double> a, List<Double> b, List<JitPredicate> test) {

    boolean isTest() {
        return !test.isEmpty();
    }
}
