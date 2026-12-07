CREATE DATABASE IF NOT EXISTS test
USE test
CREATE TABLE IF NOT EXISTS t1(deviceId STRING TAG, attr1 STRING ATTRIBUTE, s1 INT64 FIELD)
insert into t1(time, deviceId, attr1, s1) values(1000, 'd1', 'a1', 10)
insert into t1(time, deviceId, attr1, s1) values(1000, 'd2', 'a2', 11)
insert into t1(time, deviceId, attr1, s1) values(2000, 'd2', 'xx', 12)
insert into t1(time, deviceId, attr1, s1) values(4000, 'd1', 'a1', 13)
flush
insert into t1(time, deviceId, attr1, s1) values(5000, 'd3', 'a3', 10)
insert into t1(time, deviceId, attr1, s1) values(6000, 'd4', 'a4', 11)
clear attribute cache
insert into t1(time, deviceId, attr1, s1) values(3000, 'd2', 'a2', 12)
insert into t1(time, deviceId, attr1, s1) values(2000, 'd1', 'a1', 13)
flush
clear attribute cache
CREATE TABLE IF NOT EXISTS t2(deviceId STRING TAG, attr1 STRING ATTRIBUTE, s1 INT64 FIELD)
insert into t2(time, deviceId, attr1, s1) values(1000, 'd1', 'a1', 10)
insert into t2(time, deviceId, attr1, s1) values(1000, 'd2', 'a2', 11)
insert into t2(time, deviceId, attr1, s1) values(2000, 'd2', 'xx', 12)
insert into t2(time, deviceId, attr1, s1) values(4000, 'd1', 'a1', 13)
insert into t2(time, deviceId, attr1, s1) values(5000, 'd3', 'a3', 10)
insert into t2(time, deviceId, attr1, s1) values(6000, 'd4', 'a4', 11)
clear attribute cache
insert into t2(time, deviceId, attr1, s1) values(3000, 'd2', 'a2', 12)
insert into t2(time, deviceId, attr1, s1) values(2000, 'd1', 'a1', 13)
clear attribute cache
clear all cache
select distinct(deviceId) from test.t1 order by deviceId
select distinct(deviceId) from test.t2 order by deviceId
select distinct(attr1) from test.t1 order by attr1
select distinct(attr1) from test.t2 order by attr1
select distinct(deviceId) from test.t1 where time > 3000 order by deviceId
select distinct(deviceId) from test.t2 where time > 3000 order by deviceId
select distinct(attr1) from test.t1 where time = 5000 order by attr1
select distinct(attr1) from test.t2 where time = 5000 order by attr1
select distinct(deviceId) from test.t1 where s1 = 11 order by deviceId
select distinct(deviceId) from test.t2 where s1 = 11 order by deviceId
select distinct(attr1) from test.t1 where s1 > 11 order by attr1
select distinct(attr1) from test.t2 where s1 > 11 order by attr1
USE test
CREATE TABLE IF NOT EXISTS t3(deviceId STRING TAG, attr1 STRING ATTRIBUTE, s1 INT64 FIELD)
insert into t3(time, deviceId, attr1, s1) values(1000, 'd1', 'a1', 10)
insert into t3(time, deviceId, attr1, s1) values(1000, 'd2', 'a2', 11)
insert into t3(time, deviceId, attr1, s1) values(2000, 'd2', 'xx', 12)
insert into t3(time, deviceId, attr1, s1) values(4000, 'd1', 'a1', 13)
flush
delete from test.t3
clear all cache
CREATE TABLE IF NOT EXISTS t4(deviceId STRING TAG, attr1 STRING ATTRIBUTE, s1 INT64 FIELD)
insert into t4(time, deviceId, attr1, s1) values(1000, 'd1', 'a1', 10)
insert into t4(time, deviceId, attr1, s1) values(1000, 'd2', 'a2', 11)
insert into t4(time, deviceId, attr1, s1) values(2000, 'd2', 'xx', 12)
insert into t4(time, deviceId, attr1, s1) values(4000, 'd1', 'a1', 13)
delete from test.t4
clear all cache
select distinct(deviceId) from test.t3 order by deviceId
select distinct(deviceId) from test.t4 order by deviceId
select distinct(attr1) from test.t3 order by attr1
select distinct(attr1) from test.t4 order by attr1
