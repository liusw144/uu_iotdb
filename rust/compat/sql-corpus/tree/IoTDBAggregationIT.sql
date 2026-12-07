CREATE DATABASE root.vehicle.d0
CREATE DATABASE root.vehicle.d1
CREATE TIMESERIES root.vehicle.d0.s0 WITH DATATYPE=INT32, ENCODING=RLE
CREATE TIMESERIES root.vehicle.d0.s1 WITH DATATYPE=INT64, ENCODING=RLE
CREATE TIMESERIES root.vehicle.d0.s2 WITH DATATYPE=FLOAT, ENCODING=RLE
CREATE TIMESERIES root.vehicle.d0.s3 WITH DATATYPE=TEXT, ENCODING=PLAIN
CREATE TIMESERIES root.vehicle.d0.s4 WITH DATATYPE=BOOLEAN, ENCODING=PLAIN
CREATE TIMESERIES root.vehicle.d0.s5 WITH DATATYPE=STRING, ENCODING=PLAIN
CREATE TIMESERIES root.vehicle.d0.s6 WITH DATATYPE=BLOB, ENCODING=PLAIN
CREATE TIMESERIES root.vehicle.d0.s7 WITH DATATYPE=DATE, ENCODING=PLAIN
CREATE TIMESERIES root.vehicle.d0.s8 WITH DATATYPE=TIMESTAMP, ENCODING=PLAIN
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
SELECT count(temperature) FROM root.ln.wf01.wt01 WHERE time > 3
SELECT count(temperature) FROM root.ln.wf01.wt01 WHERE time > 3 order by time desc
SELECT min_time(temperature) FROM root.ln.wf01.wt01 WHERE time > 3
SELECT min_time(temperature) FROM root.ln.wf01.wt01 WHERE temperature > 3
SELECT max(root.temperature) from root.ln.wf01.wt01
SELECT count(s0),count(s1),count(s2),count(s3),count(s5),count(s6),count(s7),count(s8) FROM root.vehicle.d0 WHERE time >= 6000 AND time <= 9000
SELECT count(s0),count(s1),count(s2),count(s3),count(s5),count(s6),count(s7),count(s8) FROM root.vehicle.d0
SELECT count(s0),count(s1),count(s2),count(s3),count(s5),count(s6),count(s7),count(s8) FROM root.vehicle.d0 WHERE time >= 6000 AND time <= 9000 order by time desc
SELECT count(s0),count(s1),count(s2),count(s3),count(s5),count(s6),count(s7),count(s8) FROM root.vehicle.d0 order by time desc
SELECT first_value(s0),first_value(s1),first_value(s2),first_value(s3),first_value(s5),first_value(s6),first_value(s7),first_value(s8) FROM root.vehicle.d0 WHERE time >= 1500 AND time <= 9000
SELECT first_value(s0),first_value(s1),first_value(s2),first_value(s3),first_value(s5),first_value(s6),first_value(s7),first_value(s8)FROM root.vehicle.d0
SELECT first_value(s0),first_value(s1),first_value(s2),first_value(s3),first_value(s5),first_value(s6),first_value(s7),first_value(s8) FROM root.vehicle.d0 WHERE time >= 1500 AND time <= 9000 order by time desc
SELECT last_value(s0),last_value(s2),last_value(s5),last_value(s6),last_value(s7),last_value(s8) FROM root.vehicle.d0 WHERE time >= 1500 AND time < 9000
SELECT last_value(s0),last_value(s2),last_value(s5),last_value(s6),last_value(s7),last_value(s8) FROM root.vehicle.d0 WHERE time <= 1600
SELECT last_value(s0),last_value(s2),last_value(s5),last_value(s6),last_value(s7),last_value(s8) FROM root.vehicle.d0 WHERE time <= 2200
SELECT last_value(s0),last_value(s2),last_value(s5),last_value(s6),last_value(s7),last_value(s8) FROM root.vehicle.d0 WHERE time <= 2200 order by time desc
SELECT last_value(s0),last_value(s2),last_value(s5),last_value(s6),last_value(s7),last_value(s8) FROM root.vehicle.d0 WHERE time >= 1500 AND time < 9000 order by time desc
SELECT max_time(s0),min_time(s2),max_time(s5),min_time(s5),max_time(s6),min_time(s6),max_time(s7),min_time(s7),max_time(s8),min_time(s8) FROM root.vehicle.d0 WHERE time >= 100 AND time < 9000
SELECT max_time(s0),min_time(s2) FROM root.vehicle.d0 WHERE time <= 2500 AND time > 1800
SELECT max_time(s0),min_time(s2),max_time(s5),min_time(s5),max_time(s6),min_time(s6),max_time(s7),min_time(s7),max_time(s8),min_time(s8) FROM root.vehicle.d0 WHERE time >= 100 AND time < 9000 order by time desc
SELECT first_value(temperature),last_value(temperature) FROM root.ln.wf01.wt01 WHERE time > 1 AND time < 5
SELECT max_value(s0),min_value(s2),max_value(s5),min_value(s5),max_value(s7),min_value(s7),max_value(s8),min_value(s8) FROM root.vehicle.d0 WHERE time >= 100 AND time < 9000
SELECT max_value(s0),min_value(s2) FROM root.vehicle.d0 WHERE time < 2500
SELECT max_value(s0),min_value(s2),max_value(s5),min_value(s5),max_value(s7),min_value(s7),max_value(s8),min_value(s8) FROM root.vehicle.d0 WHERE time >= 100 AND time < 9000 order by time desc
SELECT sum(s0),avg(s2)FROM root.vehicle.d0 WHERE time >= 6000 AND time <= 9000
SELECT sum(s0),avg(s2)FROM root.vehicle.d0 WHERE time >= 1000 AND time <= 2000
SELECT sum(s0),avg(s2)FROM root.vehicle.d0 WHERE time >= 6000 AND time <= 9000 order by time desc
SELECT avg(s3) FROM root.vehicle.d0 WHERE time >= 6000 AND time <= 9000
SELECT sum(s3)FROM root.vehicle.d0 WHERE time >= 6000 AND time <= 9000
SELECT avg(s4)FROM root.vehicle.d0 WHERE time >= 6000 AND time <= 9000
SELECT sum(s4)FROM root.vehicle.d0 WHERE time >= 6000 AND time <= 9000
SELECT avg(status) FROM root.ln.wf01.wt01
SELECT sum(s0), avg(s2), avg(s0), sum(s2)FROM root.vehicle.d0 WHERE time >= 6000 AND time <= 9000
SELECT sum(s0), avg(s2), avg(s0), sum(s2)FROM root.vehicle.d0 WHERE time >= 1000 AND time <= 2000
SELECT sum(s0), count(s0), avg(s2), avg(s0)FROM root.vehicle.d0 WHERE time >= 6000 AND time <= 9000
SELECT sum(s2), count(s0), avg(s2), avg(s1), count(s2),sum(s0)FROM root.vehicle.d0 WHERE time >= 6000 AND time <= 9000
SELECT max_time(s1) FROM root.sg.d1 where time < 15
flush
flush
flush
select count(s1), sum(s1) from root.test.noDataRegion
select count(s1), sum(s1) from root.test.noDataRegion align by device
SELECT max_by(time, s0) FROM root.vehicle.d0 WHERE time >= 100 AND time < 9000
SELECT max_by(time,s0) FROM root.vehicle.d0 WHERE time < 2500
SELECT max_by(time,s0) FROM root.vehicle.d0 WHERE time >= 100 AND time < 9000 order by time desc
SELECT min_by(time, s0) FROM root.vehicle.d0 WHERE time >= 100 AND time < 9000
SELECT min_by(time,s0) FROM root.vehicle.d0 WHERE time < 2500
SELECT min_by(time,s0) FROM root.vehicle.d0 WHERE time >= 100 AND time < 9000 order by time desc
