CREATE DATABASE root.vehicle
CREATE DATABASE root.other
CREATE TIMESERIES root.vehicle.d0.s0 WITH DATATYPE=INT32, ENCODING=RLE
CREATE TIMESERIES root.vehicle.d0.s1 WITH DATATYPE=INT64, ENCODING=RLE
CREATE TIMESERIES root.vehicle.d0.s2 WITH DATATYPE=FLOAT, ENCODING=RLE
CREATE TIMESERIES root.vehicle.d0.s3 WITH DATATYPE=TEXT, ENCODING=PLAIN
CREATE TIMESERIES root.vehicle.d0.s4 WITH DATATYPE=BOOLEAN, ENCODING=PLAIN
CREATE TIMESERIES root.vehicle.d1.s0 WITH DATATYPE=INT32, ENCODING=RLE
CREATE TIMESERIES root.other.d1.s0 WITH DATATYPE=FLOAT, ENCODING=RLE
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
insert into root.vehicle.d0(timestamp,s1) values(2000-01-01T08:00:00+08:00, 100)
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
insert into root.vehicle.d0(timestamp,s3) values(2000-01-01T08:00:00+08:00, 'good')
insert into root.vehicle.d0(timestamp,s4) values(100, false)
insert into root.vehicle.d0(timestamp,s4) values(100, true)
insert into root.vehicle.d1(timestamp,s0) values(1,999)
insert into root.vehicle.d1(timestamp,s0) values(1000,888)
insert into root.other.d1(timestamp,s0) values(2, 3.14)
insert into root.other.d2(timestamp,s6) values(6, 6.66)
select * from root.vehicle.** align by device
select * from root.vehicle.** order by time asc limit 5 offset 1 align by device
select * from root.vehicle.** order by device desc, time desc limit 5 offset 1 align by device
select s0,s0,s1 from root.vehicle.d0, root.vehicle.d1 align by device
select s0,s0,s1 from root.vehicle.* limit 10 offset 1 align by device
select * from root.vehicle.d0 limit 1 slimit 3 soffset 1 align by device
select s0,s1,s2 from root.vehicle.* slimit 2 soffset 1 align by device
select * from root.vehicle.* where s0 > 0 AND s1 < 200 align by device
select s0 from root.vehicle.d0 where s1 < 200 align by device
select s0 from root.vehicle.d0 where s1 < 200 and s2 > 10 align by device
select count(s0),max_value(s1),max_value(s2),last_value(s3),last_value(s4) from root.vehicle.d1,root.vehicle.d0 align by device
select s0 from root.*.* align by device
select count(s0) from root.*.* align by device
select s0,s0,s1,* from root.vehicle.*, root.vehicle.d0, root.vehicle.d1 where time < 20 align by device
select s0, s1, s2, s3, s4, s5 from root.vehicle.* align by device
select * from root.vehicle.d* align by device
select * from root.vehicle.* where s1 == 1101 align by device
create timeseries root.good.d1.s1 WITH DATATYPE=INT32
create timeseries root.good.d1.s2 WITH DATATYPE=INT32
create timeseries root.good.d2.s1 WITH DATATYPE=INT32
create timeseries root.good.d2.s2 WITH DATATYPE=INT32
create timeseries root.good.d3.s2 WITH DATATYPE=INT32
insert into root.good.d1(time, s1, s2) values(1, 10, 20)
insert into root.good.d2(time, s1, s2) values(1, 12, 22)
insert into root.good.d3(time, s2) values(1, 33)
select s1 from root.good.** where s2 > 1 align by device
