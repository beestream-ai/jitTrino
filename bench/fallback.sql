SELECT count(*) FROM @T
SELECT orderkey, linenumber, extendedprice FROM @T WHERE quantity > 49 AND shipdate < DATE '1992-02-01' ORDER BY orderkey, linenumber LIMIT 5
SELECT returnflag, min(shipdate), max(shipdate), max(extendedprice) FROM @T GROUP BY returnflag ORDER BY returnflag
SELECT shipmode, count(*) FROM @T WHERE shipmode IN ('AIR', 'MAIL') GROUP BY shipmode ORDER BY shipmode
SELECT count(*), sum(extendedprice) FROM @T WHERE comment LIKE '%special requests%'
SELECT linestatus, approx_distinct(orderkey) FROM @T GROUP BY linestatus ORDER BY linestatus
SELECT shipdate, sum(quantity) FROM @T WHERE shipdate BETWEEN DATE '1995-03-01' AND DATE '1995-03-05' GROUP BY shipdate ORDER BY shipdate
