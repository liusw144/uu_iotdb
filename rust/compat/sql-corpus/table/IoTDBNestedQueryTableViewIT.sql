CREATE DATABASE root.vehicle
CREATE TIMESERIES root.vehicle.d1.s1 with datatype=INT32,encoding=PLAIN
CREATE TIMESERIES root.vehicle.d1.s2 with datatype=INT32,encoding=PLAIN
CREATE TIMESERIES root.vehicle.d1.s3 with datatype=TEXT,encoding=PLAIN
CREATE TIMESERIES root.vehicle.d1.s4 with datatype=STRING,encoding=PLAIN
CREATE TIMESERIES root.vehicle.d1.s5 with datatype=DATE,encoding=PLAIN
CREATE TIMESERIES root.vehicle.d1.s6 with datatype=TIMESTAMP,encoding=PLAIN
CREATE TIMESERIES root.vehicle2.d1.s1 with datatype=FLOAT,encoding=PLAIN
CREATE TIMESERIES root.vehicle2.d1.s2 with datatype=DOUBLE,encoding=PLAIN
CREATE TIMESERIES root.vehicle2.d1.empty with datatype=DOUBLE,encoding=PLAIN
CREATE TIMESERIES root.likeTest.d1.s1 with datatype=TEXT,encoding=PLAIN
CREATE TIMESERIES root.likeTest.d1.s2 with datatype=STRING,encoding=PLAIN
insert into root.vehicle.d1(timestamp,s5) values(1,'2024-01-01')
insert into root.vehicle.d1(timestamp,s5) values(2,'2024-01-02')
insert into root.vehicle.d1(timestamp,s5) values(3,'2024-01-03')
insert into root.likeTest.d1(timestamp,s1,s2) values(1,'abcdef', '123456')
insert into root.likeTest.d1(timestamp,s1,s2) values(2,'_abcdef', '123\456')
insert into root.likeTest.d1(timestamp,s1,s2) values(3,'abcdef%', '123#456')
CREATE DATABASE db
USE db
create view vehicle1(device_id STRING TAG, s1 INT32 FIELD, s2 INT32 FIELD, s3 TEXT FIELD, s4 STRING FIELD, s5 DATE FIELD, s6 TIMESTAMP FIELD) as root.vehicle.**
create view vehicle2(device_id STRING TAG, s1 FLOAT FIELD, s2 DOUBLE FIELD, empty DOUBLE FIELD) as root.vehicle2.**
create view likeTest(device_id STRING TAG, s1 TEXT FIELD, s2 STRING FIELD) as root.likeTest.**
select time, s1, s2, sin(sin(s1) * sin(s2) + cos(s1) * cos(s1)) + sin(sin(s1 - s1 + s2) * sin(s2) + cos(s1) * cos(s1)), asin(sin(asin(sin(s1 - s2 / (-s1))))) from vehicle2
USE db
USE db
SELECT time, 1 + s1 FROM vehicle1 where device_id='d1'
SELECT time, (1 + 4) * 2 / 10 + s1 FROM vehicle1 where device_id='d1'
USE db
SELECT time, 1 + s1, 1 + s1 FROM vehicle1 where device_id='d1'
USE db
SELECT time, s1, s1 + 1, 1 + s1, s1 * 2, 2 * s1 FROM vehicle1 where device_id='d1'
USE db
SELECT time, s1, s1 + 1 + 2, (s1 + 1) + 2, s1 + (1 + 2), s1 * 2 * 3, s1 * (2 * 3), (s1 * 2) * 3 FROM vehicle1 where device_id='d1'
USE db
SELECT time, s1, (s1 + 1) * 2, s1 * 2 + 1 * 2, (s1 + 1) / 2, s1 / 2 + 1 / 2 FROM vehicle1 where device_id='d1'
USE db
SELECT time, 1 + s1 * 2 + 1, (1 + s1) * 2 + 1, (1 + s1) * (2 + 1) FROM vehicle1 where device_id='d1'
SELECT time, 1 - s1 / 2 + 1, (1 - s1) / 2 + 1, (1 - s1) / (2 + 1) FROM vehicle1 where device_id='d1'
USE db
USE db
SELECT s1 FROM likeTest where s1 LIKE 'abcdef'
SELECT s1 FROM likeTest where s1 LIKE '\_%' escape '\'
SELECT s2 FROM likeTest where s2 LIKE '12345_'
SELECT s2 FROM likeTest where s2 LIKE '%\\%' escape '\'
SELECT s2 FROM likeTest where s2 LIKE '123##456' escape '#'
