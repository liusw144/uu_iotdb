CREATE DATABASE root.vehicle
CREATE TIMESERIES root.vehicle.d0.s0 WITH DATATYPE=INT32, ENCODING=RLE
CREATE TIMESERIES root.vehicle.d0.s1 WITH DATATYPE=INT64, ENCODING=RLE
CREATE TIMESERIES root.vehicle.d0.s2 WITH DATATYPE=FLOAT, ENCODING=RLE
insert into root.vehicle.d0(timestamp,s0) values(1,101)
insert into root.vehicle.d0(timestamp,s0) values(2,198)
insert into root.vehicle.d0(timestamp,s0) values(100,99)
insert into root.vehicle.d0(timestamp,s0) values(101,99)
insert into root.vehicle.d0(timestamp,s0) values(102,80)
insert into root.vehicle.d0(timestamp,s0) values(103,99)
insert into root.vehicle.d0(timestamp,s0) values(104,90)
insert into root.vehicle.d0(timestamp,s0) values(105,99)
insert into root.vehicle.d0(timestamp,s0) values(106,99)
insert into root.vehicle.d0(timestamp,s0) values(2,10000)
insert into root.vehicle.d0(timestamp,s0) values(50,10000)
insert into root.vehicle.d0(timestamp,s0) values(1000,22222)
insert into root.vehicle.d0(timestamp,s1) values(1,1101)
insert into root.vehicle.d0(timestamp,s1) values(2,198)
insert into root.vehicle.d0(timestamp,s1) values(100,199)
insert into root.vehicle.d0(timestamp,s1) values(101,199)
insert into root.vehicle.d0(timestamp,s1) values(102,180)
insert into root.vehicle.d0(timestamp,s1) values(103,199)
insert into root.vehicle.d0(timestamp,s1) values(104,190)
insert into root.vehicle.d0(timestamp,s1) values(105,199)
insert into root.vehicle.d0(timestamp,s1) values(2,40000)
insert into root.vehicle.d0(timestamp,s1) values(50,50000)
insert into root.vehicle.d0(timestamp,s1) values(1000,55555)
insert into root.vehicle.d0(timestamp,s2) values(1000,55555)
insert into root.vehicle.d0(timestamp,s2) values(2,2.22)
insert into root.vehicle.d0(timestamp,s2) values(3,3.33)
insert into root.vehicle.d0(timestamp,s2) values(4,4.44)
insert into root.vehicle.d0(timestamp,s2) values(102,10.00)
insert into root.vehicle.d0(timestamp,s2) values(105,11.11)
insert into root.vehicle.d0(timestamp,s2) values(1000,1000.11)
insert into root.vehicle.d0(timestamp,s1) values(2000-01-01T08:00:00+08:00, 100)
CREATE DATABASE root.db
CREATE TIMESERIES root.db.d1.s1 INT32
insert into root.db.d1(timestamp,s1) values(0, 0)
insert into root.db.d1(timestamp,s1) values(1, 1)
insert into root.db.d1(timestamp,s1) values(2, 2)
insert into root.db.d1(timestamp,s1) values(3, 3)
insert into root.db.d1(timestamp,s1) values(4, 4)
flush
insert into root.db.d1(timestamp,s1) values(5, 5)
insert into root.db.d1(timestamp,s1) values(6, 6)
insert into root.db.d1(timestamp,s1) values(7, 7)
insert into root.db.d1(timestamp,s1) values(8, 8)
insert into root.db.d1(timestamp,s1) values(9, 9)
flush
insert into root.db.d1(timestamp,s1) values(10, 10)
insert into root.db.d1(timestamp,s1) values(11, 11)
insert into root.db.d1(timestamp,s1) values(12, 12)
insert into root.db.d1(timestamp,s1) values(13, 13)
insert into root.db.d1(timestamp,s1) values(14, 14)
CREATE DATABASE test
USE test
CREATE VIEW vehicle(device STRING TAG, s0 INT32 FIELD, s1 INT64 FIELD, s2 FLOAT FIELD) as root.vehicle.**
CREATE VIEW db(device STRING TAG, s1 INT32 FIELD) as root.db.**
SELECT time,s1 FROM vehicle WHERE time<200 limit 3
SELECT time,s0 FROM vehicle WHERE s1 > 190 limit 3
SELECT time,s1,s2 FROM vehicle WHERE s1 > 190 or s2 < 10.0 offset 2 limit 3
SELECT time,s2 FROM vehicle WHERE s1 > 190 or s2 < 10.0 offset 1 limit 3
select s1 from db where time > 1 offset 1 limit 1
select s1 from db where time > 1 offset 3 limit 1
select s1 from db where time > 1 offset 5 limit 1
select s1 from db where time > 1 offset 10 limit 1
select s1 from db order by time limit 1 offset 1
select s1 from db order by device limit 1 offset 1
