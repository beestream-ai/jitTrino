SELECT returnflag, linestatus, sum(quantity), sum(extendedprice * (1 - discount)), count(*) FROM @T GROUP BY returnflag, linestatus ORDER BY returnflag, linestatus
SELECT sum(extendedprice * discount) FROM @T WHERE shipdate >= DATE '1994-01-01' AND shipdate < DATE '1995-01-01' AND quantity < 24
