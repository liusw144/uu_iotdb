CREATE DATABASE IF NOT EXISTS test
USE test
CREATE TABLE IF NOT EXISTS vehicle0(deviceId STRING TAG, s0 INT32 FIELD, s1 INT64 FIELD, s2 FLOAT FIELD, s3 TEXT FIELD, s4 BOOLEAN FIELD)
DROP DATABASE IF EXISTS test
use test
create table t1(device_id string tag, s0 int32 field, s1 int32 field, s3 int32 field)
insert into t1(time, device_id, s0, s1, s3) values (10, 'device_1', 100, 100, 200)
insert into t1(time, device_id, s0, s1, s3) values (150, 'device_1', 100, 100, 200)
insert into t1(time, device_id, s0, s1, s3) values (202, 'device_1', 100, 100, 200)
delete from t1 where time <= 200 and device_id='device_1'
insert into t1(time, device_id, s0, s1, s3) values (10, 'device_1', 100, 100, 200)
insert into t1(time, device_id, s0, s1, s3) values (10, 'device_1', 100, 100, 200)
delete from t1 where time <= 200 and device_id='device_1'
select * from t1
insert into t1(time, device_id, s0, s1, s3) values (10, 'device_1', 100, 100, 200)
delete from t1 where time <= 200 and device_id='device_1'
select * from t1
use test
create table t2(device_id string tag, s0 int32 field, s1 int32 field, s3 int32 field)
insert into t2(time, device_id, s0, s1, s3) values (10, 'device_1', 100, 100, 200)
insert into t2(time, device_id, s0, s1, s3) values (150, 'device_1', 100, 100, 200)
insert into t2(time, device_id, s0, s1, s3) values (202, 'device_1', 100, 100, 200)
delete from t2 where time <= 200 and device_id='device_1'
select * from t2
insert into t2(time, device_id, s0, s1, s3) values (10, 'device_1', 100, 100, 200)
delete from t2 where time <= 200 and device_id='device_1'
select * from t2
use test
CREATE TABLE vehicle1(deviceId STRING TAG, s0 INT32 FIELD, s1 INT64 FIELD, s2 FLOAT FIELD, s3 TEXT FIELD, s4 BOOLEAN FIELD, attr1 ATTRIBUTE)
insert into vehicle1(time, deviceId, s0) values (10, 'd0', 310)
insert into vehicle1(time, deviceId, s3) values (10, 'd0','text')
insert into vehicle1(time, deviceId, s4) values (10, 'd0',true)
DELETE FROM vehicle1 WHERE s0 <= 300 AND s0 > 0
DELETE FROM vehicle1 WHERE s1 = 'text'
DELETE FROM vehicle1 WHERE s3 = 'text'
DELETE FROM vehicle1 WHERE s4 != true
DELETE FROM vehicle1 WHERE time < 10 and deviceId > 'd0'
DELETE FROM vehicle1 WHERE time < 10 and deviceId is not null
DELETE FROM vehicle1 WHERE time < 10 and deviceId = null
DELETE FROM vehicle1 WHERE true
DELETE FROM vehicleNonExist
SELECT s0 FROM vehicle1
SELECT s3 FROM vehicle1
SELECT s4 FROM vehicle1
use test
CREATE TABLE delete_by_attr(deviceId STRING TAG, attr1 ATTRIBUTE, attr2 ATTRIBUTE, s1 INT32 FIELD)
INSERT INTO delete_by_attr(time, deviceId, attr1, attr2, s1) VALUES (1, 'd1', 'red', 'small', 1),(2, 'd1', 'red', 'small', 2),(1, 'd2', 'red', 'large', 3),(2, 'd2', 'red', 'large', 4),(1, 'd3', 'blue', 'small', 5),(2, 'd3', 'blue', 'small', 6)
DELETE FROM delete_by_attr WHERE attr1 = 'red' AND attr2 = 'small'
SELECT deviceId, s1 FROM delete_by_attr ORDER BY deviceId, s1
use test
CREATE TABLE ad_stor_001(device_id STRING TAG, color STRING ATTRIBUTE, value INT32 FIELD)
INSERT INTO ad_stor_001(time, device_id, color, value) VALUES (1, 'd1', 'red', 1)
INSERT INTO ad_stor_001(time, device_id, color, value) VALUES (2, 'd1', 'red', 2)
INSERT INTO ad_stor_001(time, device_id, color, value) VALUES (3, 'd1', 'red', 3)
INSERT INTO ad_stor_001(time, device_id, color, value) VALUES (4, 'd1', 'red', 4)
INSERT INTO ad_stor_001(time, device_id, color, value) VALUES (1, 'd2', 'blue', 5)
SELECT COUNT(*) FROM ad_stor_001
DELETE FROM ad_stor_001 WHERE color = 'red' AND time = 2
SELECT COUNT(*) FROM ad_stor_001
FLUSH
SELECT COUNT(*) FROM ad_stor_001
SELECT device_id, time, color, value FROM ad_stor_001 ORDER BY device_id, time
use test
CREATE TABLE delete_by_attr_tag_time(deviceId STRING TAG, site STRING TAG, attr1 ATTRIBUTE, attr2 ATTRIBUTE, s1 INT32 FIELD)
INSERT INTO delete_by_attr_tag_time(time, deviceId, site, attr1, attr2, s1) VALUES (1, 'd1', 'north', 'red', 'small', 11),(2, 'd1', 'north', 'red', 'small', 12),(3, 'd1', 'north', 'red', 'small', 13),(4, 'd1', 'north', 'red', 'small', 14),(1, 'd2', 'south', 'red', 'small', 21),(2, 'd2', 'south', 'red', 'small', 22),(2, 'd3', 'north', 'blue', 'small', 32),(3, 'd4', 'north', 'red', 'large', 43)
DELETE FROM delete_by_attr_tag_time WHERE time >= 2 AND time <= 3 AND site = 'north' AND attr1 = 'red' AND attr2 = 'small'
SELECT deviceId, time, s1 FROM delete_by_attr_tag_time ORDER BY deviceId, time
use test
CREATE TABLE delete_by_attr_or_null(deviceId STRING TAG, site STRING TAG, attr1 ATTRIBUTE, attr2 ATTRIBUTE, s1 INT32 FIELD)
INSERT INTO delete_by_attr_or_null(time, deviceId, site, attr1, attr2, s1) VALUES (1, 'd1', 'north', 'red', 'small', 11),(2, 'd1', 'north', 'red', 'small', 12),(1, 'd2', 'north', 'blue', 'small', 21),(2, 'd2', 'north', 'blue', 'small', 22),(1, 'd3', 'south', 'red', 'large', 31),(2, 'd3', 'south', 'red', 'large', 32)
INSERT INTO delete_by_attr_or_null(time, deviceId, site, attr1, s1) VALUES (1, 'd4', 'north', 'red', 41),(2, 'd4', 'north', 'red', 42)
DELETE FROM delete_by_attr_or_null WHERE (attr1 = 'red' AND site = 'north' AND time = 1) OR (attr2 IS NULL AND time = 2)
SELECT deviceId, time, s1 FROM delete_by_attr_or_null ORDER BY deviceId, time
use test
CREATE TABLE delete_by_attr_other_ops(deviceId STRING TAG, attr1 ATTRIBUTE, attr2 ATTRIBUTE, s1 INT32 FIELD)
INSERT INTO delete_by_attr_other_ops(time, deviceId, attr1, attr2, s1) VALUES (1, 'd1', 'a', 'x', 11),(2, 'd1', 'a', 'x', 12),(1, 'd2', 'b', 'y', 21),(2, 'd2', 'b', 'y', 22),(1, 'd3', 'c', 'z', 31),(2, 'd3', 'c', 'z', 32)
INSERT INTO delete_by_attr_other_ops(time, deviceId, attr2, s1) VALUES (1, 'd4', 'null_attr1', 41),(2, 'd4', 'null_attr1', 42)
DELETE FROM delete_by_attr_other_ops WHERE attr1 > 'b' AND time = 1
SELECT deviceId, time, s1 FROM delete_by_attr_other_ops ORDER BY deviceId, time
DELETE FROM delete_by_attr_other_ops WHERE attr1 != 'a' AND time = 2
SELECT deviceId, time, s1 FROM delete_by_attr_other_ops ORDER BY deviceId, time
DELETE FROM delete_by_attr_other_ops WHERE attr1 <= 'a' AND time = 1
SELECT deviceId, time, s1 FROM delete_by_attr_other_ops ORDER BY deviceId, time
DELETE FROM delete_by_attr_other_ops WHERE attr1 IS NOT NULL
SELECT deviceId, time, s1 FROM delete_by_attr_other_ops ORDER BY deviceId, time
use test
CREATE TABLE delete_by_attr_like(deviceId STRING TAG, attr1 ATTRIBUTE, attr2 ATTRIBUTE, s1 INT32 FIELD)
INSERT INTO delete_by_attr_like(time, deviceId, attr1, attr2, s1) VALUES (1, 'd1', 'red-small', 'a', 11),(2, 'd1', 'red-small', 'a', 12),(1, 'd2', 'red-large', 'b', 21),(2, 'd2', 'red-large', 'b', 22),(1, 'd3', 'blue-small', 'c', 31),(2, 'd3', 'blue-small', 'c', 32)
DELETE FROM delete_by_attr_like WHERE attr1 LIKE 'red%' AND time = 1
SELECT deviceId, time, s1 FROM delete_by_attr_like ORDER BY deviceId, time
use test
CREATE TABLE delete_by_attr_in(deviceId STRING TAG, attr1 ATTRIBUTE, attr2 ATTRIBUTE, s1 INT32 FIELD)
INSERT INTO delete_by_attr_in(time, deviceId, attr1, attr2, s1) VALUES (1, 'd1', 'red', 'small', 11),(2, 'd1', 'red', 'small', 12),(1, 'd2', 'blue', 'large', 21),(2, 'd2', 'blue', 'large', 22),(1, 'd3', 'green', 'small', 31),(2, 'd3', 'green', 'small', 32)
DELETE FROM delete_by_attr_in WHERE attr1 IN ('red', 'blue') AND time = 1
SELECT deviceId, time, s1 FROM delete_by_attr_in ORDER BY deviceId, time
use test
CREATE TABLE delete_by_attr_mixed_ops(deviceId STRING TAG, site STRING TAG, attr1 ATTRIBUTE, attr2 ATTRIBUTE, attr3 ATTRIBUTE, s1 INT32 FIELD)
INSERT INTO delete_by_attr_mixed_ops(time, deviceId, site, attr1, attr2, attr3, s1) VALUES (1, 'd1', 'north', 'red-a', 'small', 'enabled', 11),(2, 'd1', 'north', 'red-a', 'small', 'enabled', 12),(3, 'd1', 'north', 'red-a', 'small', 'enabled', 13),(4, 'd1', 'north', 'red-a', 'small', 'enabled', 14),(5, 'd1', 'north', 'red-a', 'small', 'enabled', 15),(2, 'd2', 'north', 'blue-a', 'small', 'enabled', 22),(3, 'd3', 'south', 'red-b', 'medium', 'enabled', 33),(3, 'd4', 'north', 'red-c', 'large', 'enabled', 43)
INSERT INTO delete_by_attr_mixed_ops(time, deviceId, site, attr1, attr2, s1) VALUES (3, 'd5', 'north', 'red-d', 'medium', 53)
DELETE FROM delete_by_attr_mixed_ops WHERE time >= 2 AND time <= 4 AND site = 'north' AND attr1 != 'blue-a' AND attr1 LIKE 'red%' AND attr2 IN ('small', 'medium') AND attr3 IS NOT NULL
SELECT deviceId, site, time, s1 FROM delete_by_attr_mixed_ops ORDER BY deviceId, time
use test
CREATE TABLE delete_by_attr_no_tag(attr1 ATTRIBUTE, attr2 ATTRIBUTE, s1 INT32 FIELD)
INSERT INTO delete_by_attr_no_tag(time, attr1, attr2, s1) VALUES (1, 'red', 'small', 11),(2, 'blue', 'large', 12),(3, 'blue', 'large', 13),(4, 'red', 'small', 14)
show devices from delete_by_attr_no_tag
show devices from delete_by_attr_no_tag where attr1 = 'red' AND attr2 = 'small'
INSERT INTO delete_by_attr_no_tag(time, attr1, attr2, s1) VALUES (2, 'blue', 'large', 12),(4, 'red', 'small', 14)
show devices from delete_by_attr_no_tag
DELETE FROM delete_by_attr_no_tag WHERE time >= 2 AND time <= 4 AND attr1 = 'red' AND attr2 = 'small'
SELECT time, s1 FROM delete_by_attr_no_tag ORDER BY time
use test
CREATE TABLE delete_by_attr_null_tag(deviceId STRING TAG, site STRING TAG, attr1 ATTRIBUTE, s1 INT32 FIELD)
INSERT INTO delete_by_attr_null_tag(time, deviceId, site, attr1, s1) VALUES (1, 'd1', 'north', 'red', 11),(2, 'd1', 'north', 'red', 12),(1, 'd2', 'south', 'blue', 21),(2, 'd2', 'south', 'blue', 22)
INSERT INTO delete_by_attr_null_tag(time, deviceId, attr1, s1) VALUES (1, 'd3', 'red', 31),(2, 'd3', 'red', 32),(1, 'd4', 'blue', 41),(2, 'd4', 'blue', 42)
DELETE FROM delete_by_attr_null_tag WHERE attr1 = 'red' AND site IS NULL AND time = 2
SELECT deviceId, site, time, s1 FROM delete_by_attr_null_tag ORDER BY deviceId, time
use test
CREATE TABLE delete_by_attr_invalid_ops(deviceId STRING TAG, attr1 ATTRIBUTE, s1 INT32 FIELD)
INSERT INTO delete_by_attr_invalid_ops(time, deviceId, attr1, s1) VALUES (1, 'd1', 'a', 11),(1, 'd2', 'b', 21)
DELETE FROM delete_by_attr_invalid_ops WHERE attr1 = 1
DELETE FROM delete_by_attr_invalid_ops WHERE attr1 = null
DELETE FROM delete_by_attr_invalid_ops WHERE attr1 IS DISTINCT FROM 'a'
use test
CREATE TABLE delete_by_tag_not_null(deviceId STRING TAG, site STRING TAG, attr1 ATTRIBUTE, s1 INT32 FIELD)
INSERT INTO delete_by_tag_not_null(time, deviceId, site, attr1, s1) VALUES (1, 'd1', 'north', 'red', 11),(2, 'd1', 'north', 'red', 12),(1, 'd2', 'south', 'blue', 21),(2, 'd2', 'south', 'blue', 22)
INSERT INTO delete_by_tag_not_null(time, deviceId, attr1, s1) VALUES (1, 'd3', 'green', 31),(2, 'd3', 'green', 32),(1, 'd4', 'red', 41),(2, 'd4', 'red', 42)
DELETE FROM delete_by_tag_not_null WHERE site IS NOT NULL AND time = 1
SELECT deviceId, site, time, s1 FROM delete_by_tag_not_null ORDER BY deviceId, time
DELETE FROM delete_by_tag_not_null WHERE site IS NOT NULL AND attr1='red'
SELECT deviceId, site, time, s1 FROM delete_by_tag_not_null ORDER BY deviceId, time
use test
CREATE TABLE delete_by_attr_limit(deviceId STRING TAG, attr1 ATTRIBUTE, s1 INT32 FIELD)
INSERT INTO delete_by_attr_limit(time, deviceId, attr1, s1) VALUES
DELETE FROM delete_by_attr_limit WHERE attr1 = 'same'
use test
CREATE DATABASE ln3
use ln3
CREATE TABLE vehicle3(deviceId STRING TAG, s0 INT32 FIELD, s1 INT64 FIELD, s2 FLOAT FIELD, s3 TEXT FIELD, s4 BOOLEAN FIELD)
INSERT INTO vehicle3(time, deviceId, s4) values(1509465600000, 'd0', true)
INSERT INTO vehicle3(time, deviceId, s4) VALUES(NOW(), 'd0', false)
delete from vehicle3 where time <= NOW()
flush
delete from vehicle3 where time <= NOW()
select s4 from vehicle3
CREATE DATABASE time_column_rename
use time_column_rename
CREATE TABLE vehicle(ts time, deviceId STRING TAG, s0 INT32 FIELD)
INSERT INTO vehicle(ts, deviceId, s0) VALUES(1, 'd0', 1)
INSERT INTO vehicle(ts, deviceId, s0) VALUES(2, 'd0', 2)
DELETE FROM vehicle WHERE ts <= 1
SELECT ts, s0 FROM vehicle
use test
DELETE FROM vehicle4 WHERE time >= 300
SELECT s0 FROM vehicle4
DELETE FROM vehicle4 WHERE time <= 150
SELECT s1 FROM vehicle4
DELETE FROM vehicle4 WHERE time > 50 and time <= 250
SELECT * FROM vehicle4
use test
SELECT last(time), last_by(s0,time), last_by(s1,time), last_by(s2,time), last_by(s3,time), last_by(s4,time) FROM vehicle4 where deviceId = 'd0'
DELETE FROM vehicle4 WHERE time >= 300
SELECT s0 FROM vehicle4
use test
DELETE FROM vehicle5
SELECT s0 FROM vehicle5
use deletion
DELETE FROM vehicle5
SELECT s0 FROM vehicle5
use test
DELETE FROM vehicle6 WHERE time <= 300 and time > 150 and deviceId = 'd0'
SELECT s0 FROM vehicle6
DELETE FROM vehicle6 WHERE time <= 200 and deviceId = 'd1'
SELECT s0 FROM vehicle6
use test
DELETE FROM vehicle7 WHERE time > 1500 and time <= 9000
SELECT s0 FROM vehicle7
use test
DELETE FROM vehicle8 WHERE time > 150 and time <= 300
DELETE FROM vehicle8 WHERE time > 300 and time <= 400
DELETE FROM vehicle8 WHERE time > 500 and time <= 800
DELETE FROM vehicle8 WHERE time > 900 and time <= 1100
DELETE FROM vehicle8 WHERE time > 1500 and time <= 1650
flush
SELECT s0 FROM vehicle8
use test
insert into vehicle9(time, deviceId, s2) values(9,'d0',9.8)
insert into vehicle9(time, deviceId, s2) values(11, 'd0', 4.5)
select * from vehicle9
delete from vehicle9
select * from vehicle9
use test
INSERT INTO vehicle10_2(Time, deviceId, s4) VALUES (2022-10-11 10:20:50,'d0', true),(2022-10-11 10:20:51,'d0',true)
DELETE FROM vehicle10_1 WHERE time >2022-10-11 10:20:50
select * from vehicle10_2
use test
INSERT INTO vehicle11(time, deviceId, s4) VALUES(300, 'device,1', true)
INSERT INTO vehicle11(time, deviceId, s4) VALUES(500, 'device,2', false)
select * from vehicle11
DELETE FROM vehicle11 WHERE time <= 400 and deviceId = 'device,1'
select * from vehicle11
DELETE FROM vehicle11 WHERE deviceId = 'device,2'
select * from vehicle11
use test
use test
use test
flush
use test
flush
use test
use test
use test
drop database if exists test
create database if not exists test
use test
FLUSH
create database if not exists db1
use db1
flush
drop database if exists test
SET CONFIGURATION inner_compaction_task_selection_mods_file_threshold='1024'
drop database if exists test
drop database if exists test
SET CONFIGURATION inner_compaction_task_selection_mods_file_threshold='1024'
drop database if exists test
drop database if exists test
USE test
drop database if exists test
create database if not exists test
use test
FLUSH
create database if not exists test
use test
create database if not exists test
use test
create database if not exists test
use test
flush
CREATE DATABASE IF NOT EXISTS db1
CREATE DATABASE IF NOT EXISTS db2
CREATE DATABASE IF NOT EXISTS db3
USE db2
drop database if exists test
SET CONFIGURATION inner_compaction_task_selection_mods_file_threshold='1024'
SET CONFIGURATION inner_seq_performer='FAST'
drop database if exists test
SET CONFIGURATION inner_seq_performer='read_chunk'
CREATE DATABASE IF NOT EXISTS db1
USE db1
CREATE TABLE case_sensitivity (tag1 TAG, s1 INT32)
INSERT INTO case_sensitivity (time, tag1, s1) VALUES (1, 'd1', 1)
INSERT INTO case_sensitivity (time, tag1, s1) VALUES (2, 'd2', 2)
INSERT INTO case_sensitivity (time, tag1, s1) VALUES (3, 'd3', 3)
DELETE FROM DB1.case_sensitivity where time = 1
select * from db1.case_sensitivity order by time
DELETE FROM db1.CASE_sensitivity where time = 2
select * from db1.case_sensitivity order by time
DELETE FROM db1.CASE_sensitivity where TAG1 = 'd3'
select * from db1.case_sensitivity order by time
SET CONFIGURATION enable_seq_space_compaction='false'
create database if not exists test
use test
create table table1(deviceId STRING TAG, s0 INT32 FIELD)
FLUSH
DELETE FROM test.table1 WHERE deviceId = 'd0'
SET CONFIGURATION enable_seq_space_compaction='false'
create database if not exists test
use test
create table table1(deviceId STRING TAG, s0 INT32 FIELD)
FLUSH
DELETE FROM test.table1 WHERE deviceId = 'd0'
SELECT * FROM test.table1
use deletion
flush
use deletion
flush
CREATE TABLE IF NOT EXISTS delete_by_tag (deviceId STRING TAG, s1 INT32 FIELD)
insert into delete_by_tag (time, deviceId, s1) values (1, 'sensor', 1)
insert into delete_by_tag (time, deviceId, s1) values (2, 'sensor', 2)
insert into delete_by_tag (time, deviceId, s1) values (3, 'sensor', 3)
insert into delete_by_tag (time, deviceId, s1) values (4, 'sensor', 4)
DELETE FROM delete_by_tag WHERE deviceId = 'sensor'
select * from delete_by_tag order by time
insert into delete_by_tag (time, deviceId, s1) values (1, 'sensor', 1)
insert into delete_by_tag (time, deviceId, s1) values (2, 'sensor', 2)
insert into delete_by_tag (time, deviceId, s1) values (3, 'sensor', 3)
insert into delete_by_tag (time, deviceId, s1) values (4, 'sensor', 4)
FLUSH
DELETE FROM delete_by_tag WHERE deviceId = 'sensor'
select * from delete_by_tag order by time
DROP TABLE IF EXISTS delete_by_tag
CREATE TABLE IF NOT EXISTS drop_and_alter (s1 int32)
FLUSH
ALTER TABLE drop_and_alter DROP COLUMN s1
FLUSH
ALTER TABLE drop_and_alter DROP COLUMN s1
ALTER TABLE drop_and_alter ADD COLUMN s1 TEXT
FLUSH
select * from drop_and_alter order by time
DROP TABLE IF EXISTS drop_and_alter
CREATE DATABASE IF NOT EXISTS deletion
DROP DATABASE IF EXISTS deletion
use test
flush
flush
use deletion
flush
flush
use test
use test
create table last_empty0(deviceId string tag, s0 int32 field)
insert into last_empty0(time, deviceId, s0) values (1, 'd0', 1)
flush
select last_by(s0, time) from last_empty0 where deviceId = 'nope'
use test
create table last_empty4(deviceId string tag, s0 int32 field, s1 int32 field)
insert into last_empty4(time, deviceId, s0, s1) values (1, 'd0', 1, 2)
flush
select last_by(s0, s1, time) from last_empty4 where deviceId = 'nope'
use test
create table last_empty1(deviceId string tag, s0 int32 field, s1 int64 field)
insert into last_empty1(time, deviceId, s0, s1) values (1, 'd0', 1, 2)
flush
select last_by(s0, time), last_by(s1, time) from last_empty1 where deviceId = 'nope'
use test
create table last_empty2(deviceId string tag, s0 int32 field)
insert into last_empty2(time, deviceId, s0) values (1, 'd0', 1)
flush
select deviceId, last_by(s0, time) from last_empty2 where deviceId = 'nope' group by deviceId
use test
create table last_empty3(deviceId string tag, s0 int32 field)
insert into last_empty3(time, deviceId, s0) values (1, 'd0', 1)
flush
delete from last_empty3 where deviceId = 'd0'
select last_by(s0, time) from last_empty3 where deviceId = 'd0'
select last_by(s0, time) from last_empty3 where deviceId = 'd0'
