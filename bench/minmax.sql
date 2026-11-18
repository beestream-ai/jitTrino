SELECT returnflag, min(shipdate), max(shipdate), max(extendedprice) FROM @T GROUP BY returnflag ORDER BY returnflag
SELECT min(extendedprice), max(extendedprice), min(quantity), max(discount) FROM @T
SELECT returnflag, linestatus, min(orderkey), max(orderkey), sum(quantity), count(*) FROM @T WHERE shipdate < DATE '1995-01-01' GROUP BY returnflag, linestatus ORDER BY 1, 2
SELECT linenumber, min(receiptdate), max(commitdate), avg(tax) FROM @T GROUP BY linenumber ORDER BY linenumber
SELECT shipdate, min(extendedprice), max(extendedprice), count(*) FROM @T WHERE shipdate BETWEEN DATE '1995-03-01' AND DATE '1995-03-10' GROUP BY shipdate ORDER BY shipdate
SELECT min(shipdate), max(quantity), count(*) FROM @T WHERE shipdate > DATE '2000-01-01'
SELECT shipmode, min(discount), max(tax), min(linenumber) FROM @T WHERE shipmode IN ('AIR', 'RAIL') GROUP BY shipmode ORDER BY shipmode
SELECT max(extendedprice * (1 - discount)), min(extendedprice * (1 - discount)) FROM @T WHERE quantity < 5
