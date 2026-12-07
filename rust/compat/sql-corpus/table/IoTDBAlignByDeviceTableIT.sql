CREATE DATABASE db
use db
create table vehicle(device_id STRING TAG, s0 INT32 FIELD, s1 INT64 FIELD, s2 FLOAT FIELD, s3 STRING FIELD, s4 BOOLEAN FIELD)
insert into vehicle(time, device_id, s0) values(1,'d0', 101)
insert into vehicle(time, device_id, s0) values(2,'d0', 198)
insert into vehicle(time, device_id, s0) values(100,'d0', 99)
insert into vehicle(time, device_id, s0) values(101,'d0', 99)
insert into vehicle(time, device_id, s0) values(102,'d0', 80)
insert into vehicle(time, device_id, s0) values(103,'d0', 99)
insert into vehicle(time, device_id, s0) values(104,'d0', 90)
insert into vehicle(time, device_id, s0) values(105,'d0', 99)
insert into vehicle(time, device_id, s0) values(106,'d0', 99)
insert into vehicle(time, device_id, s0) values(2,'d0', 10000)
insert into vehicle(time, device_id, s0) values(50,'d0', 10000)
insert into vehicle(time, device_id, s0) values(1000,'d0', 22222)
insert into vehicle(time, device_id, s1) values(1,'d0', 1101)
insert into vehicle(time, device_id, s1) values(2,'d0', 198)
insert into vehicle(time, device_id, s1) values(100,'d0', 199)
insert into vehicle(time, device_id, s1) values(101,'d0', 199)
insert into vehicle(time, device_id, s1) values(102,'d0', 180)
insert into vehicle(time, device_id, s1) values(103,'d0', 199)
insert into vehicle(time, device_id, s1) values(104,'d0', 190)
insert into vehicle(time, device_id, s1) values(105,'d0', 199)
insert into vehicle(time, device_id, s1) values(2,'d0', 40000)
insert into vehicle(time, device_id, s1) values(50,'d0', 50000)
insert into vehicle(time, device_id, s1) values(1000,'d0', 55555)
insert into vehicle(time, device_id, s1) values(2000-01-01T00:00:00+08:00,'d0', 100)
insert into vehicle(time, device_id, s2) values(1000,'d0', 55555)
insert into vehicle(time, device_id, s2) values(2,'d0', 2.22)
insert into vehicle(time, device_id, s2) values(3,'d0', 3.33)
insert into vehicle(time, device_id, s2) values(4,'d0', 4.44)
insert into vehicle(time, device_id, s2) values(102,'d0', 10.00)
insert into vehicle(time, device_id, s2) values(105,'d0', 11.11)
insert into vehicle(time, device_id, s2) values(1000,'d0', 1000.11)
insert into vehicle(time, device_id, s3) values(60,'d0', 'aaaaa')
insert into vehicle(time, device_id, s3) values(70,'d0', 'bbbbb')
insert into vehicle(time, device_id, s3) values(80,'d0', 'ccccc')
insert into vehicle(time, device_id, s3) values(101,'d0', 'ddddd')
insert into vehicle(time, device_id, s3) values(102,'d0', 'fffff')
insert into vehicle(time, device_id, s3) values(2000-01-01T00:00:00+08:00,'d0', 'good')
insert into vehicle(time, device_id, s4) values(100,'d0', false)
insert into vehicle(time, device_id, s4) values(100,'d0', true)
insert into vehicle(time, device_id, s0) values(1,'d1', 999)
insert into vehicle(time, device_id, s0) values(1000,'d1', 888)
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
