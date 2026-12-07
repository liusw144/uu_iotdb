insert into root.turbine.d1(timestamp,s1) values(1,1.0)
flush
insert into root.turbine.d1(timestamp,s1) values(2,1.0)
insert into root.turbine.d1(timestamp,s1) values(3,1.0)
SELECT s1 FROM root.turbine.d1
insert into root.turbine.d1(timestamp,s1) values(1,1)
insert into root.turbine.d1(timestamp,s1) values(2,2)
insert into root.turbine.d1(timestamp,s1) values(3,3)
delete from root.turbine.d1.s1 where time<=1
SELECT s1 FROM root.turbine.d1
flush
delete from root.turbine.d1.s1 where time<=2
SELECT s1 FROM root.turbine.d1
insert into root.turbine.d1(timestamp,s1) values(1,1)
insert into root.turbine.d1(timestamp,s1) values(2,2)
insert into root.turbine.d1(timestamp,s1) values(3,1)
insert into root.turbine.d1(timestamp,s1) values(4,2)
SELECT s1 FROM root.turbine.d1 where time > 3
insert into root.turbine.d1(timestamp,s1) values(1,1)
insert into root.turbine.d1(timestamp,s1) values(2,2)
insert into root.turbine.d1(timestamp,s2) values(1,1)
insert into root.turbine.d1(timestamp,s2) values(2,2)
SELECT s2 FROM root.turbine.d1
insert into root.turbine1.d1(timestamp,s1,s2) values(1,1.1,2.2)
delete timeseries root.turbine1.d1.s1
create timeseries root.turbine1.d1.s1 with datatype=INT32, encoding=RLE, compression=SNAPPY
select * from root.turbine1.**
insert into root.turbine1.d1(timestamp,s1,s2) values(1,1.1,2.2)
delete timeseries root.turbine1.d1.s1
select * from root.turbine1.**
create timeseries root.turbine1.d1.s1 with datatype=INT64
insert into root.turbine1.d1(timestamp,s1) values(1,1)
insert into root.turbine1.d1(timestamp,s1) values(2,1)
flush
create timeseries root.turbine1.d1.s2 with datatype=BOOLEAN
insert into root.turbine1.d1(timestamp,s2) values(3,true)
insert into root.turbine1.d1(timestamp,s2) values(4,true)
select s1 from root.turbine1.d1 where time < 3
insert into root.turbine1.d1(timestamp,s1,s2) values(1,1.1,2.2)
select * from root.turbine1.**
create timeseries root.sg.d1.s1 with datatype=int32
insert into root.sg.d1(time,s1) values(2,2)
flush
insert into root.sg.d1(time,s1) values(1,1)
select s1 from root.sg.d1
select s1 from root.sg.d1
