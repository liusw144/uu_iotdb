CREATE DATABASE root.vehicle.d0
CREATE DATABASE root.vehicle.d1
CREATE TIMESERIES root.vehicle.d0.s0 WITH DATATYPE=INT32, ENCODING=RLE
CREATE TIMESERIES root.vehicle.d0.s1 WITH DATATYPE=INT64, ENCODING=RLE
CREATE TIMESERIES root.vehicle.d0.s2 WITH DATATYPE=FLOAT, ENCODING=RLE
CREATE TIMESERIES root.vehicle.d0.s3 WITH DATATYPE=TEXT, ENCODING=PLAIN
CREATE TIMESERIES root.vehicle.d0.s4 WITH DATATYPE=BOOLEAN, ENCODING=PLAIN
insert into root.vehicle1.d0(time,s0) values (10,310)
insert into root.vehicle1.d0(time,s3) values (10,'text')
insert into root.vehicle1.d0(time,s4) values (10,true)
DELETE FROM root.vehicle1.d0.s0 WHERE s0 <= 300 AND s0 > 0
DELETE FROM root.vehicle1.d0.s3 WHERE s3 = 'text'
DELETE FROM root.vehicle1.d0.s4 WHERE s4 != true
SELECT s0 FROM root.vehicle1.d0
SELECT s3 FROM root.vehicle1.d0
SELECT s4 FROM root.vehicle1.d0
DELETE FROM root.vehicle2.d0.s0 WHERE time <= 300
DELETE FROM root.vehicle2.d0.s1,root.vehicle2.d0.s2,root.vehicle2.d0.s3 WHERE time <= 350
DELETE FROM root.vehicle2.d0.** WHERE time <= 150
SELECT * FROM root.vehicle2.d0
SELECT s0 FROM root.vehicle2.d0
SELECT s1,s2,s3 FROM root.vehicle2.d0
CREATE DATABASE root.ln3.wf01.wt01
CREATE TIMESERIES root.ln3.wf01.wt01.status WITH DATATYPE=BOOLEAN, ENCODING=PLAIN
INSERT INTO root.ln3.wf01.wt01(timestamp,status) values(1509465600000,true)
INSERT INTO root.ln3.wf01.wt01(timestamp,status) VALUES(NOW(), false)
delete from root.ln3.wf01.wt01.status where time <= NOW()
flush
delete from root.ln3.wf01.wt01.status where time <= NOW()
select status from root.ln3.wf01.wt01
DELETE FROM root.vehicle4.d0.s0 WHERE time <= 300
DELETE FROM root.vehicle4.d0.s1 WHERE time > 150
SELECT s0 FROM root.vehicle4.d0
SELECT s1 FROM root.vehicle4.d0
DELETE FROM root.vehicle4.d0.** WHERE time > 50 and time <= 250
SELECT * FROM root.vehicle4.d0
DELETE FROM root.vehicle5.d0.s0
SELECT s0 FROM root.vehicle5.d0
DELETE FROM root.vehicle6.d0.* WHERE time <= 300 and time > 150
SELECT s0 FROM root.vehicle6.d0
DELETE FROM root.vehicle6.*.s0 WHERE time <= 100
SELECT s0 FROM root.vehicle6.d0
DELETE FROM root.vehicle7.d0.s0 WHERE time > 1500 and time <= 9000
SELECT s0 FROM root.vehicle7.d0
DELETE FROM root.vehicle8.d0.s0 WHERE time > 150 and time <= 300
DELETE FROM root.vehicle8.d0.s0 WHERE time > 300 and time <= 400
DELETE FROM root.vehicle8.d0.s0 WHERE time > 500 and time <= 800
DELETE FROM root.vehicle8.d0.s0 WHERE time > 900 and time <= 1100
DELETE FROM root.vehicle8.d0.s0 WHERE time > 1500 and time <= 1650
flush
SELECT s0 FROM root.vehicle8.d0
insert into root.lz9.dev.GPS(time, latitude, longitude) values(9,3.2,9.8)
insert into root.lz9.dev.GPS(time, latitude) values(11,4.5)
select * from root.lz9.dev.GPS
delete from root.lz9.**
select * from root.lz9.dev.GPS
create timeseries root.`0`.wf01.wt01.status with datatype=BOOLEAN,encoding=PLAIN
INSERT INTO root.ln10.wf01.wt01(Time,status) VALUES (2022-10-11 10:20:50,true),(2022-10-11 10:20:51,true)
create timeseries root.sg10.wf01.wt01.status with datatype=BOOLEAN,encoding=PLAIN
DELETE FROM root.ln10.wf01.wt01.status,root.sg.wf01.wt01.status WHERE time >2022-10-11 10:20:50
select ** from root.ln10
create timeseries root.dd.wf01.wt01.status with datatype=BOOLEAN
INSERT INTO root.dd.wf01.wt01(Time,status) VALUES (2022-10-11 10:20:50,'rr')
DELETE FROM root.dd.wf01.wt01.status
select ** from root.dd
CREATE TIMESERIES root.ln11.d1.`status,01` WITH DATATYPE=BOOLEAN, ENCODING=PLAIN
INSERT INTO root.ln11.d1(timestamp,`status,01`) VALUES(300, true)
INSERT INTO root.ln11.d1(timestamp,`status,01`) VALUES(500, false)
select `status,01` from root.ln11.d1
DELETE FROM root.ln11.d1.`status,01` WHERE time <= 400
select `status,01` from root.ln11.d1
DELETE FROM root.ln11.d1.`status,01`
select `status,01` from root.ln11.d1
CREATE ALIGNED TIMESERIES root.ln12.d1 (status int32)
INSERT INTO root.ln12.d1(timestamp, status) VALUES(1, 1)
INSERT INTO root.ln12.d1(timestamp, status) VALUES(2, 2)
INSERT INTO root.ln12.d1(timestamp, status) VALUES(3, 3)
INSERT INTO root.ln12.d1(timestamp, status) VALUES(2, 2)
select status from root.ln12.d1
DELETE FROM root.ln12.d1.* WHERE time <= 2
select status from root.ln12.d1
CREATE DATABASE root.test
CREATE ALIGNED TIMESERIES root.test.g_0.d2(s_0 int32)
INSERT INTO root.test.g_0.d_2(time,s_0) VALUES(1, 1)
DELETE FROM root.test.g_0.d_2.s_0 WHERE time > 4 AND time < 0
DROP DATABASE root.test
flush
flush
