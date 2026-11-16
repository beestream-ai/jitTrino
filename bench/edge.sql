SELECT shipinstruct, count(*), sum(quantity) FROM @T GROUP BY shipinstruct ORDER BY shipinstruct
SELECT shipmode, returnflag, sum(extendedprice) FROM @T WHERE shipdate < DATE '1993-01-01' GROUP BY shipmode, returnflag ORDER BY shipmode, returnflag
SELECT linenumber, avg(discount), count(*) FROM @T WHERE quantity BETWEEN 10 AND 20 GROUP BY linenumber ORDER BY linenumber
SELECT count(*) FROM @T WHERE shipdate = DATE '1995-06-17'
