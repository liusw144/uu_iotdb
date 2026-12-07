CREATE DATABASE root.sg
CREATE TIMESERIES root.sg.d1.s1 WITH DATATYPE=BOOLEAN
CREATE TIMESERIES root.sg.d1.s2 WITH DATATYPE=FLOAT
CREATE TIMESERIES root.sg.d1.s3 WITH DATATYPE=INT32
CREATE ALIGNED TIMESERIES root.sg.d2(s1 BOOLEAN,s2 FLOAT,s3 INT32)
insert into root.sg.d1(time,s1,s2,s3) values(1,null,1.0,1)
insert into root.sg.d1(time,s1,s2,s3) values(2,true,null,2)
insert into root.sg.d1(time,s1,s2,s3) values(3,true,3.0,null)
select * from root.sg.d1
insert into root.sg.d2(time,s1,s2,s3) aligned values(1,null,1.0,1)
insert into root.sg.d2(time,s1,s2,s3) aligned values(2,true,null,2)
insert into root.sg.d2(time,s1,s2,s3) aligned values(3,true,3.0,null)
select * from root.sg.d2
