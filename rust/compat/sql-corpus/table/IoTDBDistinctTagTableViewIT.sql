CREATE DATABASE root.test
CREATE TIMESERIES root.test.t1.d1.s1 INT64
CREATE TIMESERIES root.test.t1.d2.s1 INT64
CREATE TIMESERIES root.test.t1.d3.s1 INT64
CREATE TIMESERIES root.test.t1.d4.s1 INT64
insert into root.test.t1.d1(time, s1) values(1000, 10)
insert into root.test.t1.d2(time, s1) values(1000, 11)
insert into root.test.t1.d2(time, s1) values(2000, 12)
insert into root.test.t1.d1(time, s1) values(4000, 13)
flush
insert into root.test.t1.d3(time, s1) values(5000, 10)
insert into root.test.t1.d4(time, s1) values(6000, 11)
insert into root.test.t1.d2(time, s1) values(3000, 12)
insert into root.test.t1.d1(time, s1) values(2000, 13)
flush
CREATE TIMESERIES root.test.t2.d1.s1 INT64
CREATE TIMESERIES root.test.t2.d2.s1 INT64
CREATE TIMESERIES root.test.t2.d3.s1 INT64
CREATE TIMESERIES root.test.t2.d4.s1 INT64
insert into root.test.t2.d1(time, s1) values(1000, 10)
insert into root.test.t2.d2(time, s1) values(1000, 11)
insert into root.test.t2.d2(time, s1) values(2000, 12)
insert into root.test.t2.d1(time, s1) values(4000, 13)
insert into root.test.t2.d3(time, s1) values(5000, 10)
insert into root.test.t2.d4(time, s1) values(6000, 11)
insert into root.test.t2.d2(time, s1) values(3000, 12)
insert into root.test.t2.d1(time, s1) values(2000, 13)
CREATE DATABASE IF NOT EXISTS test
USE test
CREATE VIEW t1(deviceId STRING TAG, s1 INT64 FIELD) as root.test.t1.**
CREATE VIEW t2(deviceId STRING TAG, s1 INT64 FIELD) as root.test.t2.**
select distinct(deviceId) from test.t1 order by deviceId
select distinct(deviceId) from test.t2 order by deviceId
select distinct(deviceId) from test.t1 where time > 3000 order by deviceId
select distinct(deviceId) from test.t2 where time > 3000 order by deviceId
select distinct(deviceId) from test.t1 where s1 = 11 order by deviceId
select distinct(deviceId) from test.t2 where s1 = 11 order by deviceId
