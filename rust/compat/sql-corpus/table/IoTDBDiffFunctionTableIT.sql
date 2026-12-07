CREATE DATABASE db
use db
create table table1(device_id STRING TAG, s1 INT32 FIELD, s2 FLOAT FIELD)
INSERT INTO table1(time,device_id,s1,s2) values(1, 'd1', 1, 1)
INSERT INTO table1(time,device_id,s1) values(2, 'd1', 2)
INSERT INTO table1(time,device_id,s2) values(3, 'd1', 3)
INSERT INTO table1(time,device_id,s1) values(4, 'd1', 4)
INSERT INTO table1(time,device_id,s1,s2) values(5, 'd1', 5, 5)
INSERT INTO table1(time,device_id,s2) values(6, 'd1', 6)
INSERT INTO table1(time,device_id,s1,s2) values(5000000000, 'd1', null, 7)
INSERT INTO table1(time,device_id,s1,s2) values(5000000001, 'd1', 8, null)
INSERT INTO table1(time,device_id,s1,s2) values(1, 'd2', 1, 1)
INSERT INTO table1(time,device_id,s1,s2) values(2, 'd2', 2, 2)
INSERT INTO table1(time,device_id,s1,s2) values(5000000000, 'd2', null, 3)
INSERT INTO table1(time,device_id,s1,s2) values(5000000001, 'd2', 4, null)
flush
select time,diff(s1), diff(s2) from table1 where device_id='d1'
select time, Diff(s1, false), diff(s2, false) from table1 where device_id='d1'
select time, s1, s2 from table1 where device_id='d1' and diff(s1) between 1 and 2
SELECT time, device_id, s1, diff(s1) FROM (select * from table1 where device_id='d1' ORDER by time) ORDER by time DESC
SELECT time, device_id, s1 FROM (select * from table1 where device_id='d1' ORDER by time) WHERE diff(s1) IS NOT NULL ORDER by time DESC
SELECT time, device_id, s1 FROM (select * from table1 where device_id='d1' ORDER by time) GROUP BY time, device_id, s1 HAVING diff(s1) IS NOT NULL ORDER by time DESC
SELECT time, device_id, s1 FROM (select * from table1 where device_id='d1' ORDER by time) ORDER BY coalesce(diff(s1), -1000.0) DESC, time DESC
