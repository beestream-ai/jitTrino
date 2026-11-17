SELECT shipmode, count(*) FROM @T WHERE shipmode IN ('AIR', 'MAIL') GROUP BY shipmode ORDER BY shipmode
SELECT count(*), sum(extendedprice) FROM @T WHERE shipmode = 'SHIP'
SELECT returnflag, sum(quantity) FROM @T WHERE shipmode IN ('MAIL', 'SHIP') AND shipdate >= DATE '1994-01-01' AND shipdate < DATE '1995-01-01' GROUP BY returnflag ORDER BY returnflag
SELECT count(*), sum(extendedprice * (1 - discount)) FROM @T WHERE shipinstruct LIKE 'DELIVER%'
SELECT count(*) FROM @T WHERE shipinstruct LIKE 'TAKE%' AND quantity < 10
SELECT count(*), avg(discount) FROM @T WHERE quantity IN (1, 7, 13, 49)
SELECT count(*), sum(quantity) FROM @T WHERE shipdate < DATE '1992-06-01' OR shipdate >= DATE '1998-09-01'
SELECT linestatus, count(*) FROM @T WHERE orderkey BETWEEN 1000000 AND 2000000 OR orderkey > 59000000 GROUP BY linestatus ORDER BY linestatus
SELECT count(*) FROM @T WHERE shipmode > 'MAIL' AND shipmode <= 'SHIP'
SELECT count(*) FROM @T WHERE shipmode NOT IN ('AIR', 'RAIL')
SELECT count(*) FROM @T WHERE shipinstruct = 'NONE'
SELECT returnflag, count(*) FROM @T WHERE comment LIKE 'carefully%' GROUP BY returnflag ORDER BY returnflag
SELECT orderkey, linenumber FROM @T WHERE shipmode IN ('REG AIR') AND quantity = 50 AND shipdate < DATE '1992-01-10' ORDER BY orderkey, linenumber LIMIT 5
