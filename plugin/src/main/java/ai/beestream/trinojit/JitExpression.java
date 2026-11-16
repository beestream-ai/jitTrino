package ai.beestream.trinojit;

import java.util.List;

/** A product of factors {@code a[i] * columns[i] + b[i]}; a null column is the constant 1. */
public record JitExpression(List<String> columns, List<Double> a, List<Double> b) {}
