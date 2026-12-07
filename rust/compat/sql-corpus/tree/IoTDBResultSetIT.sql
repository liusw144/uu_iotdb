CREATE DATABASE root.t1
CREATE TIMESERIES root.t1.wf01.wt01.status WITH DATATYPE=BOOLEAN, ENCODING=PLAIN
CREATE TIMESERIES root.t1.wf01.wt01.temperature WITH DATATYPE=FLOAT, ENCODING=RLE
CREATE TIMESERIES root.t1.wf01.wt01.`type` WITH DATATYPE=INT32, ENCODING=RLE
CREATE TIMESERIES root.t1.wf01.wt01.grade WITH DATATYPE=INT64, ENCODING=RLE
CREATE TIMESERIES root.t1.wf01.wt02.status WITH DATATYPE=BOOLEAN, ENCODING=PLAIN
CREATE TIMESERIES root.t1.wf01.wt02.temperature WITH DATATYPE=FLOAT, ENCODING=RLE
CREATE TIMESERIES root.t1.wf01.wt02.`type` WITH DATATYPE=INT32, ENCODING=RLE
CREATE TIMESERIES root.t1.wf01.wt02.grade WITH DATATYPE=INT64, ENCODING=RLE
CREATE TIMESERIES root.sg.dev.status WITH DATATYPE=text,ENCODING=PLAIN
insert into root.sg.dev(time,status) values(1,3.14)
insert into root.t1.wf01.wt01(timestamp, status, `type`, grade) values (1000, true, 1, 1000)
insert into root.t1.wf01.wt01(timestamp, status, `type`, grade) values (2000, false, 2, 2000)
select count(status) from root.t1.wf01.wt01
select `type` from root.t1.wf01.wt01 where time = 1000 limit 1
select grade from root.t1.wf01.wt01 where time = 1000 limit 1
select status from root.sg.dev
select * from root.sg1.d1
select * from root.t1.wf01.wt02
show timeseries root.sg1.**
show devices root.sg1.**
CREATE TIMESERIES root.sg1.d1.s1 WITH DATATYPE=INT64, ENCODING=RLE, COMPRESSOR=SNAPPY
CREATE TIMESERIES root.sg1.d1.s2 WITH DATATYPE=INT64, ENCODING=RLE, COMPRESSOR=SNAPPY
CREATE TIMESERIES root.sg1.d1.s3 WITH DATATYPE=INT64, ENCODING=RLE, COMPRESSOR=SNAPPY
insert into root.sg1.d1(timestamp, s3) values(103, 1)
insert into root.sg1.d1(timestamp, s3) values(104, 1)
insert into root.sg1.d1(timestamp, s3) values(105, 1)
select * from root.**
select last s1 from root.sg.d1
