CREATE DATABASE root.vehicle
CREATE ALIGNED TIMESERIES root.vehicle.d0(s0 INT32 ENCODING=RLE, s1 INT64 ENCODING=RLE, s2 FLOAT ENCODING=RLE, s3 TEXT ENCODING=PLAIN, s4 BOOLEAN ENCODING=PLAIN)
DELETE FROM root.vehicle.d0.* WHERE time <= 10000
insert into root.vehicle.d0(time,s0) aligned values (10,310)
insert into root.vehicle.d0(time,s3) aligned values (10,'text')
insert into root.vehicle.d0(time,s4) aligned values (10,true)
DELETE FROM root.vehicle.d0.s0 WHERE s0 <= 300 AND s0 > 0
DELETE FROM root.vehicle.d0.s3 WHERE s3 = 'text'
DELETE FROM root.vehicle.d0.s4 WHERE s4 != true
SELECT s0 FROM root.vehicle.d0
SELECT s3 FROM root.vehicle.d0
SELECT s4 FROM root.vehicle.d0
DELETE FROM root.vehicle.d0.s0 WHERE time <= 300
DELETE FROM root.vehicle.d0.s1,root.vehicle.d0.s2,root.vehicle.d0.s3 WHERE time <= 350
DELETE FROM root.vehicle.d0.** WHERE time <= 150
SELECT * FROM root.vehicle.d0
SELECT s0 FROM root.vehicle.d0
SELECT s1,s2,s3 FROM root.vehicle.d0
CREATE DATABASE root.ln.wf01.wt01
CREATE TIMESERIES root.ln.wf01.wt01.status WITH DATATYPE=BOOLEAN, ENCODING=PLAIN
INSERT INTO root.ln.wf01.wt01(timestamp,status) values(1509465600000,true)
INSERT INTO root.ln.wf01.wt01(timestamp,status) VALUES(NOW(), false)
delete from root.ln.wf01.wt01.status where time <= NOW()
flush
delete from root.ln.wf01.wt01.status where time <= NOW()
select status from root.ln.wf01.wt01
DELETE FROM root.vehicle.d0.s0 WHERE time <= 300
DELETE FROM root.vehicle.d0.s1 WHERE time > 150
SELECT s0 FROM root.vehicle.d0
SELECT s1 FROM root.vehicle.d0
DELETE FROM root.vehicle.d0.** WHERE time > 50 and time <= 250
SELECT * FROM root.vehicle.d0
insert into root.vehicle.d0(time,s0) aligned values (10,310)
insert into root.vehicle.d0(time,s3) aligned values (10,'text')
insert into root.vehicle.d0(time,s4) aligned values (10,true)
DELETE FROM root.vehicle.d0.s3
DELETE FROM root.vehicle.d0.s0
SELECT s0 FROM root.vehicle.d0
DELETE FROM root.vehicle.d0.* WHERE time <= 300 and time > 150
SELECT s0 FROM root.vehicle.d0
DELETE FROM root.vehicle.*.s0 WHERE time <= 100
SELECT s0 FROM root.vehicle.d0
DELETE FROM root.vehicle.d0.s0 WHERE time > 1500 and time <= 9000
SELECT s0 FROM root.vehicle.d0
DELETE FROM root.vehicle.d0.s0 WHERE time > 150 and time <= 300
DELETE FROM root.vehicle.d0.s0 WHERE time > 300 and time <= 400
DELETE FROM root.vehicle.d0.s0 WHERE time > 500 and time <= 800
DELETE FROM root.vehicle.d0.s0 WHERE time > 900 and time <= 1100
DELETE FROM root.vehicle.d0.s0 WHERE time > 1500 and time <= 1650
flush
SELECT s0 FROM root.vehicle.d0
CREATE TIMESERIES root.ln.d1.`status,01` WITH DATATYPE=BOOLEAN, ENCODING=PLAIN
INSERT INTO root.ln.d1(timestamp,`status,01`) VALUES(300, true)
INSERT INTO root.ln.d1(timestamp,`status,01`) VALUES(500, false)
select `status,01` from root.ln.d1
DELETE FROM root.ln.d1.`status,01` WHERE time <= 400
select `status,01` from root.ln.d1
DELETE FROM root.ln.d1.`status,01`
select `status,01` from root.ln.d1
CREATE ALIGNED TIMESERIES root.lz.dev.GPS(latitude FLOAT encoding=PLAIN compressor=SNAPPY, longitude FLOAT encoding=PLAIN compressor=SNAPPY)
insert into root.lz.dev.GPS(time, latitude, longitude) aligned values(9,3.2,9.8)
insert into root.lz.dev.GPS(time, latitude) aligned values(11,4.5)
insert into root.lz.dev.GPS(time, longitude) aligned values(11,6.7)
select * from root.lz.dev.GPS
delete from root.lz.dev.GPS.latitude
select * from root.lz.dev.GPS
CREATE ALIGNED TIMESERIES root.lz.dev.GPS(latitude FLOAT encoding=PLAIN compressor=SNAPPY, longitude FLOAT encoding=PLAIN compressor=SNAPPY)
insert into root.lz.dev.GPS(time, latitude, longitude) aligned values(9,3.2,9.8)
insert into root.lz.dev.GPS(time, latitude) aligned values(11,4.5)
select * from root.lz.dev.GPS
delete from root.lz.**
select * from root.lz.dev.GPS
flush
flush
flush
