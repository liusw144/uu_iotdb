CREATE DATABASE test_db
USE test_db
create table t1(device STRING TAG, a1 STRING ATTRIBUTE, s1 INT32 FIELD)
insert into t1 (time, device, a1, s1) values (1, 'd1', 'ATTR1', 1)
select * from t1 where lower(a1) = 'attr1' and device = 'd1'
