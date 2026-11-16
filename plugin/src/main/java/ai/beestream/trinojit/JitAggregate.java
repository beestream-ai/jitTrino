package ai.beestream.trinojit;

import java.util.Optional;

/** {@code sum}, {@code count} or {@code avg} of an argument column; {@code count(*)} has none. */
public record JitAggregate(String function, Optional<JitColumnHandle> argument) {}
