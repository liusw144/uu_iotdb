CREATE DATABASE root.vehicle.d0
CREATE DATABASE root.vehicle.d1
CREATE TIMESERIES root.vehicle.d0.s0 WITH DATATYPE=INT32, ENCODING=RLE
CREATE TIMESERIES root.vehicle.d0.s1 WITH DATATYPE=INT64, ENCODING=RLE
CREATE TIMESERIES root.vehicle.d0.s2 WITH DATATYPE=FLOAT, ENCODING=RLE
CREATE TIMESERIES root.vehicle.d0.s3 WITH DATATYPE=TEXT, ENCODING=PLAIN
CREATE TIMESERIES root.vehicle.d0.s4 WITH DATATYPE=BOOLEAN, ENCODING=PLAIN
CREATE TIMESERIES root.test.noDataRegion.s1 WITH DATATYPE=INT32
CREATE DATABASE root.ln.wf01.wt01
CREATE TIMESERIES root.ln.wf01.wt01.status WITH DATATYPE=BOOLEAN, ENCODING=PLAIN
CREATE TIMESERIES root.ln.wf01.wt01.temperature WITH DATATYPE=FLOAT, ENCODING=PLAIN
CREATE TIMESERIES root.ln.wf01.wt01.hardware WITH DATATYPE=INT32, ENCODING=PLAIN
INSERT INTO root.ln.wf01.wt01(timestamp,temperature,status, hardware) values(1, 1.1, false, 11)
INSERT INTO root.ln.wf01.wt01(timestamp,temperature,status, hardware) values(2, 2.2, true, 22)
INSERT INTO root.ln.wf01.wt01(timestamp,temperature,status, hardware) values(3, 3.3, false, 33 )
INSERT INTO root.ln.wf01.wt01(timestamp,temperature,status, hardware) values(4, 4.4, false, 44)
INSERT INTO root.ln.wf01.wt01(timestamp,temperature,status, hardware) values(5, 5.5, false, 55)
CREATE DATABASE root.sg
CREATE TIMESERIES root.sg.d1.s1 WITH DATATYPE=INT32, ENCODING=RLE
insert into root.sg.d1(timestamp,s1) values(5,5)
insert into root.sg.d1(timestamp,s1) values(12,12)
flush
insert into root.sg.d1(timestamp,s1) values(15,15)
insert into root.sg.d1(timestamp,s1) values(25,25)
flush
insert into root.sg.d1(timestamp,s1) values(1,111)
insert into root.sg.d1(timestamp,s1) values(20,200)
flush
flush
flush
flush
CREATE FUNCTION avg_udaf AS 'org.apache.iotdb.db.query.udf.example.UDAFAvg'
CREATE FUNCTION count_udaf AS 'org.apache.iotdb.db.query.udf.example.UDAFCount'
CREATE FUNCTION sum_udaf AS 'org.apache.iotdb.db.query.udf.example.UDAFSum'
SELECT count_udaf(s0),count_udaf(s1),count_udaf(s2),count_udaf(s3) FROM root.vehicle.d0 WHERE time >= 6000 AND time <= 9000
SELECT count_udaf(s0),count_udaf(s1),count_udaf(s2),count_udaf(s3) FROM root.vehicle.d0
SELECT count_udaf(s0),count_udaf(s1),count_udaf(s2),count_udaf(s3) FROM root.vehicle.d0 WHERE time >= 6000 AND time <= 9000 order by time desc
SELECT count_udaf(s0),count_udaf(s1),count_udaf(s2),count_udaf(s3) FROM root.vehicle.d0 order by time desc
SELECT sum_udaf(s0),avg_udaf(s2)FROM root.vehicle.d0 WHERE time >= 6000 AND time <= 9000
SELECT sum_udaf(s0),avg_udaf(s2)FROM root.vehicle.d0 WHERE time >= 1000 AND time <= 2000
SELECT sum_udaf(s0),avg_udaf(s2)FROM root.vehicle.d0 WHERE time >= 6000 AND time <= 9000 order by time desc
SELECT avg_udaf(s3) FROM root.vehicle.d0 WHERE time >= 6000 AND time <= 9000
SELECT sum_udaf(s3)FROM root.vehicle.d0 WHERE time >= 6000 AND time <= 9000
SELECT avg_udaf(s4)FROM root.vehicle.d0 WHERE time >= 6000 AND time <= 9000
SELECT sum_udaf(s4)FROM root.vehicle.d0 WHERE time >= 6000 AND time <= 9000
SELECT avg_udaf(status) FROM root.ln.wf01.wt01
