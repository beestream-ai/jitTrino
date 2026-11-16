#!/usr/bin/env bash
# Runs each query against the jit and iceberg catalogs: the same rows (numbers within 1e-9 relative,
# since sums in a different order differ in the last digits), and the warm time of each (best of
# REPEAT runs after one warm-up).
# usage: bench/compare.sh <queries file, one per line; @T is the table> [table]
set -uo pipefail
cd "$(dirname "$0")"
J=${JAVA_HOME:-$HOME/.sdkman/candidates/java/25.0.2-open}/bin/java
TABLE=${2:-lineitem_sf10}
REPEAT=${REPEAT:-3}
run() { $J -Drepeat=$((REPEAT + 1)) -Durl="jdbc:trino://127.0.0.1:8085/$1/tpch?user=bench" -cp ../env/trino-jdbc-484.jar Q.java "$2" 2>&1 | grep -v WARN; }
fail=0
while IFS= read -r q; do
  [[ -z "$q" || "$q" == \#* ]] && continue
  q=${q//@T/$TABLE}
  out_j=$(run jit "$q"); out_i=$(run iceberg "$q")
  best() { grep -E '^[0-9.]+ s, ' <<<"$1" | tail -n +2 | awk '{print $1}' | sort -g | head -1; }
  rows() { grep -vE '^[0-9.]+ s, ' <<<"$1"; }
  if grep -qi "exception" <<<"$out_j$out_i"; then
    fail=1; echo "FAIL  $q"; grep -m2 -i "exception" <<<"$out_j$out_i" | cut -c1-250; continue
  fi
  if python3 -c '
import sys
a, b = [l.split(" | ") for l in sys.argv[1].splitlines()], [l.split(" | ") for l in sys.argv[2].splitlines()]
def same(x, y):
    try:
        x, y = float(x), float(y)
        return x == y or abs(x - y) <= 1e-9 * max(abs(x), abs(y))
    except ValueError:
        return x == y
sys.exit(0 if len(a) == len(b) and all(len(r) == len(s) and all(same(x, y) for x, y in zip(r, s)) for r, s in zip(a, b)) else 1)
' "$(rows "$out_j")" "$(rows "$out_i")"; then
    echo "SAME  jit $(best "$out_j")s  iceberg $(best "$out_i")s  $q"
  else
    fail=1; echo "DIFF  $q"; echo "  jit:     $(rows "$out_j" | head -3 | tr '\n' ' ' | cut -c1-250)"; echo "  iceberg: $(rows "$out_i" | head -3 | tr '\n' ' ' | cut -c1-250)"
  fi
done < "$1"
exit $fail
