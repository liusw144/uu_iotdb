CREATE DATABASE test
USE test
CREATE TABLE t1(device STRING TAG, status BOOLEAN FIELD, temperature FLOAT FIELD, type INT32 FIELD, grade INT64 FIELD)
CREATE TABLE sg(device STRING TAG, status FLOAT FIELD)
USE test
insert into t1(time, device, status, type, grade) values (1000, 'wt01', true, 1, 1000)
insert into t1(time, device, status, type, grade) values (2000, 'wt01', false, 2, 2000)
select type from t1 where time = 1000 limit 1
select grade from t1 where time = 1000 limit 1
USE test
select * from sg
select * from sg1
select * from t1 where false
USE test
CREATE TABLE test(device STRING TAG, s1 INT64 FIELD, s2 INT64 FIELD, s3 INT64 FIELD)
insert into test(time, device, s3) values(103,'d1',1)
insert into test(time, device, s3) values(104,'d1',1)
insert into test(time, device, s3) values(105,'d1',1)
select * from test
select last s1 from sg
