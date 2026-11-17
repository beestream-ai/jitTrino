package ai.beestream.trinojit;

/**
 * One bound {@code column op constant}. Bounds with the same {@code group} form a range, all of
 * which must hold; ranges with the same clause ({@code group >> 16}) are alternatives, one of which
 * must hold; and every clause must hold. A packed-string bound ({@link JitMetadata#UNSIGNED} set in
 * {@code op}) compares {@code bits}, the bound's first 8 bytes, unsigned; any other compares the
 * column as a long with {@code bits} when it is held as one, else as a double with {@code constant}.
 */
public record JitPredicate(String column, int group, int op, double constant, long bits) {

    int clause() {
        return group >> 16;
    }
}
