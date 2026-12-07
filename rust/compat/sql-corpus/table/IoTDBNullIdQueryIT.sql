CREATE DATABASE test
USE test
CREATE TABLE testNullId(id1 STRING TAG, id2 STRING TAG, s1 INT32 FIELD, s2 BOOLEAN FIELD, s3 DOUBLE FIELD)
INSERT INTO testNullId(time,id1,id2,s1,s2,s3) values(1, null, null, 0, false, 11.1)
CREATE TABLE table1(device_id STRING TAG, color STRING ATTRIBUTE, s1 INT32 FIELD, s2 BOOLEAN FIELD, s3 INT64 FIELD)
INSERT INTO table1(time,device_id,color,s1,s2,s3) values(1, 'd1', 'green', 1, false, 11)
INSERT INTO table1(time,device_id,s1) values(5, 'd1', 5)
FLUSH
INSERT INTO table1(time,device_id,s1,s2,s3) values(4, 'd1', 4, true, 44)
INSERT INTO table1(time,device_id,color,s1) values(3, 'd1', 'green', 3)
FLUSH
INSERT INTO table1(time,device_id,s1,s2,s3) values(7, 'd1', 7, false, 77)
INSERT INTO table1(time,device_id,s1) values(6, 'd1', 6)
INSERT INTO table1(time,device_id,color,s1) values(2, 'd1', 'green', 2)
USE test
select * from testNullId where id1 is null
select * from testNullId where id1 is not null
select * from testNullId where id1 like '%'
select * from testNullId where id1 is null and id2 is null
select * from testNullId where id1 is null and id2 is null
select * from testNullId where id1 is null or id2 is null
select *, 1 from testNullId
select * from testNullId where s2 between false and true
select * from testNullId where s2 not between false and true
select time, s1 as a, s2 as a from testNullId
select time, device_id, s2, s3 from table1
select time, device_id, s2, s3 from table1 where time > 1
select time, device_id, s2, s3 from table1 where time < 7
select time, device_id, s2, s3 from table1 where time > 1 and time < 7 and s1 >= 3 and s1 <= 5
select time, device_id, s2, s3 from table1 where s2 is NULL
select time, device_id, s2, s3 from table1 where s2 IS NOT NULL OR s3 IS NOT NULL
select time from table1
select device_id from table1 where time > 1
select color from table1 where time > 1
select time, device_id from table1 where time < 7
select time, device_id, color from table1 where time < 7
select device_id, color from table1 where device_id='d1' limit 1
select color from table1 where device_id='d1' limit 1
select time from table1 where time >= 3 and time <= 5 and device_id='d1'
select time from table1 where time >= 3 and time < 6 and color='green'
select time, device_id, s2, s3 from table1 OFFSET 2 limit 1
select time, device_id, s2, s3 from table1 limit 1 OFFSET 2
select time, device_id, s2, s3 from table1 OFFSET 2
select time, device_id, s2, s3 from table1 limit 2
show current_sql_dialect
show current_user
show current_database
show version
show variables
show clusterid
show cluster_id
show current_timestamp
set sql_dialect=table
set sql_dialect=tree
create database test1
use test1
set sql_dialect=tree
insert into root.db(time,s1) values (0,1), (1, 3), (2,5)
show current_sql_dialect
