create database test
use "test"
create table turbine (tag1 string tag, s1 float field)
insert into turbine(tag1, time,s1) values('d1', 1,1.0)
flush
use "test"
insert into turbine(tag1, time,s1) values('d1', 2,1.0)
use "test"
insert into turbine(tag1, time,s1) values('d1', 3,1.0)
SELECT time, s1 FROM turbine
use "test"
insert into root.turbine.d1(time,s1) values(1,1)
insert into root.turbine.d1(time,s1) values(2,2)
insert into root.turbine.d1(time,s1) values(3,3)
use "test"
delete from root.turbine.d1.s1 where time<=1
SELECT s1 FROM root.turbine.d1
flush
delete from root.turbine.d1.s1 where time<=2
SELECT s1 FROM root.turbine.d1
create database "test"
use "test"
create table turbine (tag1 string tag, s1 int64 field, s2 boolean field)
insert into turbine(time,tag1,s1) values(1,'d1',1)
insert into turbine(time,tag1,s1) values(2,'d1',2)
use "test"
insert into turbine(time,tag1,s1) values(3,'d1',1)
insert into turbine(time,tag1,s1) values(4,'d1',2)
use "test"
SELECT Time, s1 FROM turbine where time > 3 and tag1='d1'
create database "test"
use "test"
create table turbine (tag1 string tag, s1 int64 field, s2 int64 field)
insert into turbine(time,"tag1",s1) values(1,'d1',1)
insert into turbine(time,"tag1",s1) values(2,'d1',2)
use "test"
insert into turbine(time,tag1,s2) values(1,'d1',1)
insert into turbine(time,tag1,s2) values(2,'d1',2)
use "test"
SELECT Time, s2 FROM turbine where tag1='d1'
use "test"
insert into root.turbine1.d1(time,s1,s2) values(1,1.1,2.2)
delete timeseries root.turbine1.d1.s1
create timeseries root.turbine1.d1.s1 with datatype=INT32, encoding=RLE, compression=SNAPPY
use "test"
select * from root.turbine1.**
use "test"
insert into turbine1(time,tag1,s1,s2) values(1,'d1',1.1,2.2)
delete timeseries root.turbine1.d1.s1
use "test"
select * from root.turbine1.**
create database "test"
use "test"
create table turbine1 (tag1 string tag, s1 int64 field, s2 boolean field)
insert into turbine1(time,tag1,s1) values(1,'d1',1)
insert into turbine1(time,tag1,s1) values(2,'d1',2)
insert into turbine1(time,tag1,s2) values(3,'d1',true)
insert into turbine1(time,tag1,s2) values(4,'d1',true)
use "test"
select s1 from turbine1 where time < 3 order by time
create database "test"
use "test"
create table turbine1 (tag1 string tag, s1 float field, s2 double field)
insert into turbine1(time,tag1,s1,s2) values(1,'d1',1.1,2.2)
use "test"
select * from turbine1 order by time
