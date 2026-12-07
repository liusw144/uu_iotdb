CREATE DATABASE test
USE test
CREATE TABLE table1(device STRING TAG, s1 INT32 FIELD)
INSERT INTO table1 (time, device, s1) VALUES (1, 'd1', '1')
INSERT INTO table1 (time, device, s1) VALUES (-1, 'd2', '1')
flush
select count(s1) from table1 where device = 'd1' and time < -1 group by device
use test
select count(s1) from table1 where device = 'd1' and time < -1 group by device
select device, count(s1) from table1 where (device = 'd1' or device = 'd2') and time < -1 group by device
use test
select device, count(s1) from table1 where (device = 'd1' or device = 'd2') and time <= -1 group by device
