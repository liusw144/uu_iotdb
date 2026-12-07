CREATE DATABASE db
use db
create table table1(device_id STRING TAG, s1 TEXT FIELD, s2 INT32 FIELD, s3 INT64 FIELD, s4 FLOAT FIELD, s5 DOUBLE FIELD, s6 BOOLEAN FIELD, s7 DATE FIELD, s8 TIMESTAMP FIELD, s9 STRING FIELD, s10 BLOB FIELD)
INSERT INTO table1(Time,device_id,s1,s2,s3,s4,s5,s6,s7,s8,s9,s10) values(1, 'd1', 'abcd', -1, 3, 1, 1, true, '2021-10-01', 1633046400000, 'abcd', X'abcd')
INSERT INTO table1(Time,device_id,s1) values(2, 'd1', 'test')
INSERT INTO table1(Time,device_id,s1) values(3, 'd1', 'abcdefg')
INSERT INTO table1(Time,device_id,s9) values(2, 'd1', 'test')
INSERT INTO table1(Time,device_id,s9) values(3, 'd1', 'abcdefg')
INSERT INTO table1(Time,device_id,s2,s3) values(2, 'd1', -1, 10)
INSERT INTO table1(Time,device_id,s2,s3) values(3, 'd1', 2, 3)
flush
select time,s1,SUBSTRING(s1 FROM 1),SUBSTRING(s1 FROM 1 FOR 3),s9,SUBSTRING(s9 from 1),SUBSTRING(s9 from 1 for 3) from table1
select time,s1,s9,s2,SUBSTRING(s1 from s2),SUBSTRING(s1 from s2) from table1
select time,s1,s9,s2,s3,SUBSTRING(s1 from s2 for s3),SUBSTRING(s1 from s2 for s3) from table1
select s1,SUBSTRING(s1) from table1
select SUBSTRING(s2 FROM 1 FOR 1) from table1
select SUBSTRING(s3 FROM 1 FOR 1) from table1
select SUBSTRING(s4 FROM 1 FOR 1) from table1
select SUBSTRING(s5 FROM 1 FOR 1) from table1
select SUBSTRING(s6 FROM 1 FOR 1) from table1
select SUBSTRING(s7 FROM 1 FOR 1) from table1
select SUBSTRING(s8 FROM 1 FOR 1) from table1
select SUBSTRING(s10 FROM 1 FOR 1) from table1
select SUBSTRING(s1 FROM 1.0 FOR 1) from table1
select SUBSTRING(s1 FROM 1.0 FOR 1.1) from table1
select SUBSTRING(s1 FROM 1 FOR -10) from table1
select SUBSTRING(s1 FROM 100 FOR 1) from table1
