CREATE DATABASE IF NOT EXISTS testdb
USE testdb
CREATE TABLE IF NOT EXISTS testtb(voltage FLOAT FIELD, manufacturer STRING FIELD, deviceid STRING TAG)
INSERT INTO testtb VALUES(1000, 100.0, 'a', 'd1')
INSERT INTO testtb VALUES(2000, 200.0, 'b', 'd1')
INSERT INTO testtb VALUES(1000, 300.0, 'c', 'd2')
DROP DATABASE IF EXISTS testdb
select * from cte1 where voltage > (with cte2 as materialized (select avg(voltage) as avg_voltage from testtb) select avg_voltage from cte2)
select * from cte where time > 1000 order by deviceid
select * from cte where voltage > 200 order by deviceid
select * from cte order by deviceid, voltage desc
select * from cte limit 1 offset 1
select * from cte order by deviceid
select deviceid, avg(voltage) as avg_voltage from cte group by deviceid order by deviceid
select * from cte order by deviceid
select * from cte order by id
USE testdb
Explain Analyze
select * from cte where voltage > (select avg(voltage) from cte)
select * from testtb order by deviceid
use testdb
use testdb
select * from cte2
explain with cte1 as (select * from testtb), cte2 as materialized (select time, voltage from cte1) select * from cte2
USE testdb
explain with cte1 as materialized (select * from testtb), cte2 as materialized (select time, voltage from cte1) select * from cte2
USE testdb
explain with cte1 as (select * from testtb), cte2 as materialized (select * from cte1, testtb where cte1.deviceid = testtb.deviceid) select * from cte2
USE testdb
CREATE USER tmpuser 'tmppw123456789'
USE testdb
CREATE TABLE IF NOT EXISTS testtb1(deviceid STRING TAG, voltage FLOAT FIELD)
GRANT select ON testdb.testtb TO USER tmpuser
USE testdb
USE testdb
DROP USER tmpuser
DROP TABLE IF EXISTS testtb1
USE testdb
