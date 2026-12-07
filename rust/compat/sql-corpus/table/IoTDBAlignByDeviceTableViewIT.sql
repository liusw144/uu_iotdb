CREATE DATABASE db
USE db
create view vehicle(device_id STRING TAG, s0 INT32 FIELD, s1 INT64 FIELD, s2 FLOAT FIELD, s3 TEXT FIELD, s4 BOOLEAN FIELD) as root.vehicle.**
CREATE DATABASE root.vehicle
CREATE TIMESERIES root.vehicle.d0.s0 WITH DATATYPE=INT32, ENCODING=RLE
CREATE TIMESERIES root.vehicle.d0.s1 WITH DATATYPE=INT64, ENCODING=RLE
CREATE TIMESERIES root.vehicle.d0.s2 WITH DATATYPE=FLOAT, ENCODING=RLE
CREATE TIMESERIES root.vehicle.d0.s3 WITH DATATYPE=TEXT, ENCODING=PLAIN
CREATE TIMESERIES root.vehicle.d0.s4 WITH DATATYPE=BOOLEAN, ENCODING=PLAIN
CREATE TIMESERIES root.vehicle.d1.s0 WITH DATATYPE=INT32, ENCODING=RLE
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
insert into root.vehicle.d0(timestamp,s1) values(2000-01-01T00:00:00+08:00, 100)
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
insert into root.vehicle.d0(timestamp,s3) values(2000-01-01T00:00:00+08:00, 'good')
insert into root.vehicle.d0(timestamp,s4) values(100, false)
insert into root.vehicle.d0(timestamp,s4) values(100, true)
insert into root.vehicle.d1(timestamp,s0) values(1,999)
insert into root.vehicle.d1(timestamp,s0) values(1000,888)
select * from vehicle order by device_id
select * from vehicle order by time asc, device_id offset 1 limit 5
select * from vehicle order by device_id desc, time desc offset 1 limit 5
select time, device_id, s0,s0,s1 from vehicle where device_id = 'd0' or device_id = 'd1' order by device_id
select time, device_id, s0,s0,s1 from vehicle order by device_id,time offset 1 limit 10
select * from vehicle where s0 > 0 AND s1 < 200 order by device_id
select time, device_id, s0 from vehicle where s1 < 200 order by device_id
select time, device_id, s0 from vehicle where s1 < 200 and s2 > 10 order by device_id
select time, device_id, s0,s1,s2 from vehicle where ((("time" > 10) AND ("s1" > 190)) OR ("s2" > 190.0) OR (("time" < 4) AND ("s1" > 100))) order by device_id, time
select Time, device_id, s1+1, s1+1, s1+1 as alias from vehicle where ((("time" > 10) AND ("s1" > 190)) OR ("s2" > 190.0) OR (("time" < 4) AND ("s1" > 100))) order by device_id, time
select s0,s0,s1,* from vehicle where time < 20 and (device_id='d0' or device_id='d1') order by device_id
select * from vehicle where device_id like 'd%' order by device_id
select * from vehicle where s1=1101 order by device_id
