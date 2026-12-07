SELECT * FROM table1 WHERE s1>40 ORDER BY Time, device_id LIMIT 1
SELECT * FROM table1 ORDER BY s1 DESC LIMIT 1
SELECT * FROM table1 WHERE time>1 and time<3 ORDER BY device_id DESC,time LIMIT 2
SELECT * FROM table1 ORDER BY Time DESC, device_id OFFSET 1 LIMIT 1
CREATE DATABASE db
USE db
create table table1(device_id STRING TAG, s1 INT32 FIELD)
INSERT INTO table1(Time, device_id, s1) VALUES(1, 'd1', 1), (2, 'd1', 11), (3, 'd1', 111)
INSERT INTO table1(Time, device_id, s1) VALUES(1, 'd2', 2), (2, 'd2', 22), (3, 'd2', 222)
INSERT INTO table1(Time, device_id, s1) VALUES(1, 'd3', 3), (2, 'd3', 33), (3, 'd3', 333)
CREATE DATABASE fill
USE fill
create table table1(device_id STRING TAG, s1 INT32 FIELD, s2 FLOAT FIELD)
INSERT INTO table1(Time,device_id,s1,s2) VALUES(1, 'd1', 1, null), (2, 'd1', null, 11), (3, 'd1', 111, 111.1)
INSERT INTO table1(Time,device_id,s1,s2) VALUES(1, 'd2', 2, null), (2, 'd2', 22, 22.2), (3, 'd2', 222, null)
INSERT INTO table1(Time,device_id,s1,s2) VALUES(1, 'd3', 3, null), (2, 'd3', 33, null), (3, 'd3', 333, 333.3)
