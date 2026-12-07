CREATE DATABASE IF NOT EXISTS test
USE test
CREATE TABLE IF NOT EXISTS vehicle0(deviceId STRING TAG, manufacturer STRING TAG, s0 INT32 FIELD, s1 INT64 FIELD, s2 FLOAT FIELD, s3 TEXT FIELD, s4 BOOLEAN FIELD)
CREATE TABLE IF NOT EXISTS tb_0(s0 INT32 FIELD, s1 TEXT FIELD, deviceId STRING TAG)
DROP DATABASE IF EXISTS test
USE test
select * from vehicle0 order by time, deviceId, manufacturer
INSERT INTO vehicle1 SELECT * FROM vehicle0
INSERT INTO vehicle2 TABLE vehicle0
INSERT INTO vehicle3 (SELECT * FROM vehicle0 order by time desc)
USE test
INSERT INTO vehicle1 SELECT * FROM vehicle0
select count(*) from vehicle1
INSERT INTO vehicle1(time,deviceId,manufacturer,s0,s1,s2,s3,s4) SELECT time+1000,deviceId,manufacturer,s0,s1,s2,s3,s4 FROM vehicle1
select count(*) from vehicle1
USE test
select * from tb_0 order by time, deviceId
CREATE TABLE IF NOT EXISTS tb_1(s0 INT32 FIELD, s1 TEXT FIELD, deviceId STRING TAG)
INSERT INTO tb_1 SELECT * FROM tb_0
select * from tb_1 order by time, deviceId
DROP TABLE IF EXISTS tb_1
SELECT * FROM test.vehicle0 order by time, deviceId, manufacturer
CREATE TABLE test.vehicle1(deviceId STRING TAG, manufacturer STRING TAG, s0 INT32 FIELD, s1 INT64 FIELD, s2 FLOAT FIELD, s3 TEXT FIELD, s4 BOOLEAN FIELD)
INSERT INTO test.vehicle1 SELECT * FROM test.vehicle0
USE test
CREATE TABLE IF NOT EXISTS vehicle1(deviceId STRING TAG, manufacturer STRING TAG, s1 INT64 FIELD, s2 FLOAT FIELD)
INSERT INTO vehicle1(deviceId, manufacturer, s1) SELECT deviceId, manufacturer, s1 FROM vehicle0
INSERT INTO vehicle1(time, deviceId, manufacturer) SELECT time, deviceId, manufacturer FROM vehicle0
INSERT INTO vehicle1(time, s1, s2) SELECT time, s1, s2 FROM vehicle0
SELECT deviceId, manufacturer FROM vehicle1
DELETE FROM vehicle1
INSERT INTO vehicle1(time, s2, manufacturer) SELECT time, s2, manufacturer FROM vehicle0
SELECT deviceId, manufacturer, s1, s2 FROM vehicle1
CREATE USER tmpuser 'tmppw123456789'
USE test
GRANT INSERT ON test.vehicle1 TO USER tmpuser
USE test
REVOKE INSERT ON test.vehicle1 FROM USER tmpuser
GRANT SELECT ON test.vehicle0 TO USER tmpuser
USE test
GRANT INSERT ON test.vehicle1 TO USER tmpuser
USE test
DROP USER tmpuser
SELECT window_start as time, deviceid, manufacturer, max(s1) as max_s1, sum(s2) as sum_s2 FROM TUMBLE(DATA => vehicle0, TIMECOL => 'time', SIZE => 50ms) GROUP BY window_start, window_end, deviceId, manufacturer ORDER BY window_start, deviceId, manufacturer
INSERT INTO vehicle1 (SELECT window_start as time, deviceid, manufacturer, max(s1) as max_s1, sum(s2) as sum_s2 FROM TUMBLE(DATA => vehicle0, TIMECOL => 'time', SIZE => 50ms) GROUP BY window_start, window_end, deviceId, manufacturer ORDER BY window_start, deviceId, manufacturer)
USE test
CREATE TABLE IF NOT EXISTS vehicle1(deviceId STRING TAG, manufacturer STRING TAG, max_s1 INT64 FIELD, sum_s2 DOUBLE FIELD)
USE test
USE test
CREATE TABLE IF NOT EXISTS vehicle1(deviceId STRING TAG, manufacturer STRING TAG, s0 INT64 FIELD, s1 INT64 FIELD, s2 FLOAT FIELD, s3 TEXT FIELD, s4 BOOLEAN FIELD)
USE test
CREATE TABLE IF NOT EXISTS vehicle1(deviceId STRING TAG, manufacturer STRING TAG, s0 INT32 FIELD, s1 INT64 FIELD, s2 FLOAT FIELD, s3 TEXT FIELD)
USE test
USE test
use test
SELECT * FROM vehicle1 order by time, deviceId, manufacturer
use test
use test
create table source(s1 boolean field, device_id string tag)
insert into source(time, device_id, s1) values(1, 'd1', false)
create table target(device_id string tag, s1 boolean field)
INSERT INTO target(time, device_id, s1) SELECT time, device_id, s1 FROM source
SELECT time, device_id, s1 FROM target
use test
flush
flush
