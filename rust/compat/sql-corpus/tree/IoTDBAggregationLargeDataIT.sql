CREATE DATABASE root.vehicle
CREATE TIMESERIES root.vehicle.d1.s0 WITH DATATYPE=INT32, ENCODING=RLE
CREATE TIMESERIES root.vehicle.d0.s2 WITH DATATYPE=FLOAT, ENCODING=RLE
CREATE TIMESERIES root.vehicle.d0.s3 WITH DATATYPE=TEXT, ENCODING=PLAIN
CREATE TIMESERIES root.vehicle.d0.s0 WITH DATATYPE=INT32, ENCODING=RLE
CREATE TIMESERIES root.vehicle.d0.s1 WITH DATATYPE=INT64, ENCODING=RLE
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
insert into root.vehicle.d0(timestamp,s4) values(100, false)
insert into root.vehicle.d0(timestamp,s4) values(100, true)
select last_value(s0),last_value(s1),last_value(s2),last_value(s3),last_value(s4) from root.vehicle.d0 where s1 >= 0
select last_value(s0),last_value(s1),last_value(s2),last_value(s3),last_value(s4) from root.vehicle.d0 where s1 >= 0 order by time desc
select sum(s0),sum(s1),sum(s2) from root.vehicle.d0 where s1 >= 0
select sum(s0),sum(s1),sum(s2) from root.vehicle.d0 where s1 >= 0 order by time desc
select first_value(s0),first_value(s1),first_value(s2),first_value(s3),first_value(s4) from root.vehicle.d0 where s1 >= 0
select first_value(s0),first_value(s1),first_value(s2),first_value(s3),first_value(s4) from root.vehicle.d0 where s1 >= 0 order by time desc
select avg(s0),avg(s1),avg(s2) from root.vehicle.d0 where s1 >= 0
select avg(s0),avg(s1),avg(s2) from root.vehicle.d0 where s1 >= 0 order by time desc
select count(s0),count(s1),count(s2) from root.vehicle.d0 where s1 >= 0
select count(s0),count(s1),count(s2) from root.vehicle.d0 where s1 >= 0 order by time desc
select min_time(s0),min_time(s1),min_time(s2),min_time(s3),min_time(s4) from root.vehicle.d0 where s1 >= 0
select min_time(s0),min_time(s1),min_time(s2),min_time(s3),min_time(s4) from root.vehicle.d0 where s1 >= 0 order by time desc
select min_value(s0),min_value(s1),min_value(s2) from root.vehicle.d0 where s1 < 50000 and s1 != 100
select min_value(s0),min_value(s1),min_value(s2) from root.vehicle.d0 where s1 < 50000 and s1 != 100 order by time desc
select max_value(s0),max_value(s1),max_value(s2) from root.vehicle.d0 where s1 < 50000 and s1 != 100
select max_value(s0),max_value(s1),max_value(s2) from root.vehicle.d0 where s1 < 50000 and s1 != 100 order by time desc
select extreme(s0),extreme(s1),extreme(s2) from root.vehicle.d0 where s1 < 50000 and s1 != 100
select extreme(s0),extreme(s1),extreme(s2) from root.vehicle.d0 where s1 < 50000 and s1 != 100 order by time desc
select sum(s0),count(s0),avg(s0),avg(s1),avg(s2) from root.vehicle.d0 where s1 >= 0 or s2 < 10
select sum(s0),sum(s1),sum(s2) from root.vehicle.d0 where s1 >= 0 or s2 < 10
select sum(s0),sum(s1),sum(s2) from root.vehicle.d0 where s1 >= 0 or s2 < 10 order by time desc
select first_value(s0),first_value(s1),first_value(s2),first_value(s3),first_value(s4) from root.vehicle.d0 where s1 >= 0 or s2 < 10
select first_value(s0),first_value(s1),first_value(s2),first_value(s3),first_value(s4) from root.vehicle.d0 where s1 >= 0 or s2 < 10 order by time desc
select count(s0),count(s1),count(s2),count(s3),count(s4) from root.vehicle.d0 where s1 >= 0 or s2 < 10
select max_time(s0),max_time(s1),max_time(s2),max_time(s3),max_time(s4) from root.vehicle.d0 where s1 < 50000 and s1 != 100
select max_time(s0),max_time(s1),max_time(s2),max_time(s3),max_time(s4) from root.vehicle.d0 where s1 < 50000 and s1 != 100 order by time desc
flush
