CREATE DATABASE IF NOT EXISTS testdb
USE testdb
CREATE TABLE IF NOT EXISTS testtb(deviceid STRING TAG, voltage FLOAT FIELD)
INSERT INTO testtb VALUES(1000, 'd1', 100.0)
INSERT INTO testtb VALUES(2000, 'd1', 200.0)
INSERT INTO testtb VALUES(1000, 'd2', 300.0)
DROP DATABASE IF EXISTS testdb
explain analyze with cte1 as materialized (select * from testtb1) select * from testtb, cte1 where testtb.deviceid = cte1.deviceid
Use testdb
CREATE TABLE IF NOT EXISTS testtb1(deviceid STRING TAG, voltage FLOAT FIELD)
DROP TABLE testtb1
explain analyze with cte1 as materialized (select * from testtb2) select * from testtb where testtb.deviceid in (select deviceid from cte1)
Use testdb
CREATE TABLE IF NOT EXISTS testtb2(deviceid STRING TAG, voltage FLOAT FIELD)
DROP TABLE testtb2
explain analyze with cte1 as materialized (select voltage, deviceid from testtb3) select * from testtb where testtb.deviceid in (select deviceid from cte1)
Use testdb
CREATE TABLE IF NOT EXISTS testtb3(deviceid STRING TAG, voltage FLOAT FIELD)
DROP TABLE testtb3
