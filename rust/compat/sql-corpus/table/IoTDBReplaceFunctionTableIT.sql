CREATE DATABASE db
use db
create table table1(device_id STRING TAG, s1 TEXT FIELD, s2 INT32 FIELD, s3 INT64 FIELD, s4 FLOAT FIELD, s5 DOUBLE FIELD, s6 BOOLEAN FIELD, s7 DATE FIELD, s8 TIMESTAMP FIELD, s9 STRING FIELD)
INSERT INTO table1(time,device_id,s1,s2,s3,s4,s5,s6,s7,s8,s9) values(1, 'd1', 'abcd', 1, 1, 1, 1, true, '2021-10-01', 1633046400000, 'abcd')
INSERT INTO table1(time,device_id,s1) values(2, 'd1', 'test\\')
INSERT INTO table1(time,device_id,s1) values(3, 'd1', 'abcd\\')
INSERT INTO table1(time,device_id,s9) values(2, 'd1', 'test\\')
INSERT INTO table1(time,device_id,s9) values(3, 'd1', 'abcd\\')
flush
select Time, REPLACE(s1, 'ab', 'AB'), REPLACE(s1, '\', 'a') from table1
select Time, REPLACE(s9, 'ab', 'AB'), REPLACE(s9, '\', 'a') from table1
select Time, REPLACE(s1, 'b') from table1
USE db
select REPLACE(s2, 'a', 'b') from table1
select REPLACE(s3, 'a', 'b') from table1
select REPLACE(s4, 'a', 'b') from table1
select REPLACE(s5, 'a', 'b') from table1
select REPLACE(s6, 'a', 'b') from table1
select REPLACE(s7, 'a', 'b') from table1
select REPLACE(s8, 'a', 'b') from table1
