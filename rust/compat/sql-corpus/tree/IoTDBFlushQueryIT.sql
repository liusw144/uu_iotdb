CREATE DATABASE root.vehicle.d0
CREATE TIMESERIES root.vehicle.d0.s0 WITH DATATYPE=INT32, ENCODING=RLE
insert into root.vehicle.d0(timestamp,s0) values(1,101)
insert into root.vehicle.d0(timestamp,s0) values(2,198)
insert into root.vehicle.d0(timestamp,s0) values(100,99)
insert into root.vehicle.d0(timestamp,s0) values(101,99)
insert into root.vehicle.d0(timestamp,s0) values(102,80)
insert into root.vehicle.d0(timestamp,s0) values(103,99)
insert into root.vehicle.d0(timestamp,s0) values(104,90)
insert into root.vehicle.d0(timestamp,s0) values(105,99)
insert into root.vehicle.d0(timestamp,s0) values(106,99)
flush
insert into root.vehicle.d0(timestamp,s0) values(2,10000)
insert into root.vehicle.d0(timestamp,s0) values(50,10000)
insert into root.vehicle.d0(timestamp,s0) values(1000,22222)
SELECT * FROM root.vehicle.**
CREATE DATABASE root.group1
CREATE DATABASE root.group2
CREATE DATABASE root.group3
FLUSH
FLUSH root.group1
FLUSH root.group2,root.group3
FLUSH root.group1 TRUE
FLUSH root.group2,root.group3 FALSE
SELECT * FROM root.group1,root.group2,root.group3
CREATE DATABASE root.nodatagroup1
CREATE DATABASE root.nodatagroup2
CREATE DATABASE root.nodatagroup3
FLUSH root.nodatagroup1
FLUSH root.nodatagroup2
FLUSH root.nodatagroup3
FLUSH root.nodatagroup1, root.nodatagroup2
CREATE DATABASE root.noexist.nodatagroup1
FLUSH root.noexist.nodatagroup1,root.notExistGroup1,root.notExistGroup2
FLUSH root.noexist.nodatagroup1,root.notExistGroup1,root.notExistGroup2 on local
flush
select count(*) from root.stream1.d1
flush
flush
select count(*) from root.stream2.d1
flush
select s1 from root.stream3.d1 where time >= 350000 order by time desc limit 1
