CREATE DATABASE db
USE db
create table vehicle1(device_id STRING TAG, s1 INT32 FIELD, s2 INT32 FIELD, s3 TEXT FIELD, s4 STRING FIELD, s5 DATE FIELD, s6 TIMESTAMP FIELD)
create table vehicle2(device_id STRING TAG, s1 FLOAT FIELD, s2 DOUBLE FIELD, empty DOUBLE FIELD)
create table likeTest(device_id STRING TAG, s1 TEXT FIELD, s2 STRING FIELD)
USE db
insert into vehicle1(time,device_id,s5) values(1, 'd1', '2024-01-01')
insert into vehicle1(time,device_id,s5) values(2, 'd1','2024-01-02')
insert into vehicle1(time,device_id,s5) values(3, 'd1','2024-01-03')
insert into likeTest(time,device_id,s1,s2) values(1, 'd1','abcdef', '123456')
insert into likeTest(time,device_id,s1,s2) values(2, 'd1','_abcdef', '123\456')
insert into likeTest(time,device_id,s1,s2) values(3, 'd1','abcdef%', '123#456')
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
