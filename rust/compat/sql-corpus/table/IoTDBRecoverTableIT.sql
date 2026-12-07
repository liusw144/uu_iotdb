CREATE DATABASE test
USE "test"
CREATE TABLE vehicle (tag1 string tag, s0 int32 field, s1 int64 field, s2 float field, s3 text field, s4 boolean field)
CREATE DATABASE ln
USE "ln"
CREATE TABLE wf01 (tag1 string tag, status boolean field, temperature float field, hardware int32 field)
INSERT INTO wf01(tag1, time,temperature,status, hardware) values('wt01', 1, 1.1, false, 11)
INSERT INTO wf01(tag1, time,temperature,status, hardware) values('wt01', 2, 2.2, true, 22)
INSERT INTO wf01(tag1, time,temperature,status, hardware) values('wt01', 3, 3.3, false, 33 )
INSERT INTO wf01(tag1, time,temperature,status, hardware) values('wt01', 4, 4.4, false, 44)
INSERT INTO wf01(tag1, time,temperature,status, hardware) values('wt01',5, 5.5, false, 55)
use "ln"
select count(temperature) from wf01 where time > 3
select min_time(temperature) from wf01 where time > 3
select min_time(temperature) from wf01 where temperature > 3
select max_value(s0),min_value(s2) from root.vehicle.d0 where time >= 100 and time < 9000
select max_value(s0),min_value(s2) from root.vehicle.d0 where time < 2500
select count(s0),count(s1),count(s2),count(s3) from vehicle where time >= 6000 and time <= 9000
select count(s0),count(s1),count(s2),count(s3) from vehicle
flush
flush
flush
flush
flush
