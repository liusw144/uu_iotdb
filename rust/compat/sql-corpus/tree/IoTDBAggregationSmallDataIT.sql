CREATE DATABASE root.vehicle
CREATE TIMESERIES root.vehicle.d1.s0 WITH DATATYPE=INT32, ENCODING=RLE
CREATE TIMESERIES root.vehicle.d1.s1 WITH DATATYPE=INT64, ENCODING=RLE
CREATE TIMESERIES root.vehicle.d0.s0 WITH DATATYPE=INT32, ENCODING=RLE
CREATE TIMESERIES root.vehicle.d0.s1 WITH DATATYPE=INT64, ENCODING=RLE
CREATE TIMESERIES root.vehicle.d0.s2 WITH DATATYPE=FLOAT, ENCODING=RLE
CREATE TIMESERIES root.vehicle.d0.s3 WITH DATATYPE=TEXT, ENCODING=PLAIN
CREATE TIMESERIES root.vehicle.d0.s4 WITH DATATYPE=BOOLEAN, ENCODING=PLAIN
insert into root.vehicle.d0(timestamp,s0) values(1,101)
insert into root.vehicle.d0(timestamp,s0) values(2,198)
insert into root.vehicle.d0(timestamp,s0) values(100,99)
insert into root.vehicle.d0(timestamp,s0) values(101,99)
insert into root.vehicle.d0(timestamp,s0) values(102,80)
insert into root.vehicle.d0(timestamp,s0) values(103,99)
insert into root.vehicle.d0(timestamp,s0) values(104,90)
insert into root.vehicle.d0(timestamp,s0) values(105,99)
insert into root.vehicle.d0(timestamp,s0) values(106,99)
insert into root.vehicle.d0(timestamp,s0) values(2,10000)
insert into root.vehicle.d0(timestamp,s0) values(50,10000)
insert into root.vehicle.d0(timestamp,s0) values(1000,22222)
insert into root.vehicle.d0(timestamp,s0) values(106,199)
DELETE FROM root.vehicle.d0.s0 WHERE time < 104
insert into root.vehicle.d0(timestamp,s1) values(1,1101)
insert into root.vehicle.d0(timestamp,s1) values(2,198)
insert into root.vehicle.d0(timestamp,s1) values(100,199)
insert into root.vehicle.d0(timestamp,s1) values(101,199)
insert into root.vehicle.d0(timestamp,s1) values(102,180)
insert into root.vehicle.d0(timestamp,s1) values(103,199)
insert into root.vehicle.d0(timestamp,s1) values(104,190)
insert into root.vehicle.d0(timestamp,s1) values(105,199)
insert into root.vehicle.d0(timestamp,s1) values(2,40000)
insert into root.vehicle.d0(timestamp,s1) values(50,50000)
insert into root.vehicle.d0(timestamp,s1) values(1000,55555)
insert into root.vehicle.d0(timestamp,s2) values(1000,55555)
insert into root.vehicle.d0(timestamp,s2) values(2,2.22)
insert into root.vehicle.d0(timestamp,s2) values(3,3.33)
insert into root.vehicle.d0(timestamp,s2) values(4,4.44)
insert into root.vehicle.d0(timestamp,s2) values(102,10.00)
insert into root.vehicle.d0(timestamp,s2) values(105,11.11)
insert into root.vehicle.d0(timestamp,s2) values(1000,1000.11)
insert into root.vehicle.d0(timestamp,s3) values(60,'aaaaa')
insert into root.vehicle.d0(timestamp,s3) values(70,'bbbbb')
insert into root.vehicle.d0(timestamp,s3) values(80,'ccccc')
insert into root.vehicle.d0(timestamp,s3) values(101,'ddddd')
insert into root.vehicle.d0(timestamp,s3) values(102,'fffff')
insert into root.vehicle.d1(timestamp,s0) values(1,999)
insert into root.vehicle.d1(timestamp,s0) values(1000,888)
insert into root.vehicle.d0(timestamp,s1) values(2000-01-01T08:00:00+08:00, 100)
insert into root.vehicle.d0(timestamp,s3) values(2000-01-01T08:00:00+08:00, 'good')
insert into root.vehicle.d0(timestamp,s4) values(100, false)
insert into root.vehicle.d0(timestamp,s4) values(100, true)
SELECT count(s0),count(s1),count(s2),count(s3),count(s4) FROM root.vehicle.d0 WHERE time >= 3 AND time <= 106
SELECT count(d0.s0),count(d1.s1),count(d0.s3),count(d0.s4) FROM root.vehicle
SELECT max_value(d0.s0),max_value(d1.s1),max_value(d0.s3) FROM root.vehicle
SELECT max_value(d0.s0),max_value(d1.s1) FROM root.vehicle
SELECT extreme(d0.s0),extreme(d1.s1),extreme(d0.s3) FROM root.vehicle
SELECT extreme(d0.s0),extreme(d1.s1) FROM root.vehicle
SELECT first_value(d0.s0),first_value(d1.s1),first_value(d0.s3) FROM root.vehicle
SELECT last_value(d0.s0),last_value(d1.s1),last_value(d0.s3) FROM root.vehicle
SELECT sum(d0.s0),sum(d1.s1) FROM root.vehicle
SELECT last_value(s0),last_value(s1) FROM root.vehicle.d0 WHERE s2 >= 3.33
SELECT first_value(s0),first_value(s1) FROM root.vehicle.d0 WHERE s2 >= 3.33
SELECT sum(s0),sum(s1),sum(s2) FROM root.vehicle.d0 WHERE s2 >= 3.33
SELECT avg(s0),avg(s1),avg(s2) FROM root.vehicle.d0 WHERE s2 >= 3.33
SELECT count(s0),count(s1),count(s2),count(s3),count(s4) FROM root.vehicle.d0 WHERE s2 >= 3.33
SELECT min_time(s0),min_time(s1),min_time(s2),min_time(s3),min_time(s4) FROM root.vehicle.d0 WHERE s1 < 50000 AND s1 != 100
SELECT max_time(s0),max_time(s1),max_time(s2),max_time(s3),max_time(s4) FROM root.vehicle.d0 WHERE s1 < 50000 AND s1 != 100
SELECT min_value(s0),min_value(s1),min_value(s2) FROM root.vehicle.d0 WHERE s1 < 50000 AND s1 != 100
SELECT max_value(s0),max_value(s1),max_value(s2) FROM root.vehicle.d0 WHERE s1 < 50000 AND s1 != 100
SELECT extreme(s0),extreme(s1),extreme(s2) FROM root.vehicle.d0 WHERE s1 < 50000 AND s1 != 100
SELECT * FROM root.vehicle.**
SELECT s4 FROM root.vehicle.d0
