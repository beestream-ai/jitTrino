SELECT 100.00 * sum(CASE WHEN p.type LIKE 'PROMO%' THEN l.extendedprice * (1 - l.discount) ELSE 0 END) / sum(l.extendedprice * (1 - l.discount)) FROM part_sf10 p, @T l WHERE l.partkey = p.partkey AND l.shipdate >= DATE '1995-09-01' AND l.shipdate < DATE '1995-10-01'
SELECT count(*) FROM @T l JOIN part_sf10 p ON l.partkey = p.partkey WHERE l.shipdate = DATE '1995-06-17'
SELECT count(*), sum(l.quantity) FROM @T l JOIN part_sf10 p ON l.partkey = p.partkey WHERE l.shipdate > DATE '2000-01-01'
SELECT count(*), sum(l.quantity) FROM @T l JOIN part_sf10 p ON l.partkey = p.partkey WHERE l.shipdate >= DATE '1995-01-01' AND l.shipdate < DATE '1995-02-01' AND p.size BETWEEN 10 AND 20 AND p.brand = 'Brand#23'
SELECT l.orderkey, l.linenumber, p.size, p.retailprice, p.brand FROM @T l JOIN part_sf10 p ON l.partkey = p.partkey WHERE l.shipdate = DATE '1995-06-17' AND p.size = 7 ORDER BY 1, 2 LIMIT 10
SELECT p.brand, count(*), sum(l.extendedprice) FROM @T l JOIN part_sf10 p ON l.partkey = p.partkey WHERE l.shipdate >= DATE '1996-03-01' AND l.shipdate < DATE '1996-03-08' GROUP BY p.brand ORDER BY p.brand
SELECT p.type, count(*) FROM @T l JOIN part_sf10 p ON l.partkey = p.partkey WHERE l.shipdate = DATE '1994-02-02' GROUP BY p.type ORDER BY 2 DESC, 1 LIMIT 5
SELECT l.orderkey, l.linenumber, p.name, p.container, l.shipmode FROM @T l JOIN part_sf10 p ON l.partkey = p.partkey WHERE l.shipdate = DATE '1993-07-04' ORDER BY 1, 2 LIMIT 5
SELECT sum(l.extendedprice * (1 - l.discount) * (1 + l.tax)), avg(p.retailprice) FROM @T l, part_sf10 p WHERE p.partkey = l.partkey AND l.shipdate BETWEEN DATE '1997-01-01' AND DATE '1997-01-31' AND l.shipmode IN ('AIR', 'MAIL')
SELECT count(*) FROM @T l JOIN part_sf10 p ON l.partkey = p.partkey WHERE l.shipdate >= DATE '1995-09-01' AND l.shipdate < DATE '1995-10-01' AND p.type LIKE 'PROMO%'
SELECT l.shipinstruct, count(*) FROM @T l JOIN part_sf10 p ON l.partkey = p.partkey WHERE l.shipdate = DATE '1995-06-17' GROUP BY 1 ORDER BY 1
