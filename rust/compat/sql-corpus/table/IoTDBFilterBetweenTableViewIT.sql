CREATE DATABASE root.vehicle
CREATE TIMESERIES root.vehicle.d1.s1 with datatype=INT32,encoding=PLAIN
CREATE TIMESERIES root.vehicle.d1.s2 with datatype=INT32,encoding=PLAIN
CREATE TIMESERIES root.vehicle.d1.s3 with datatype=TEXT,encoding=PLAIN
CREATE DATABASE test
USE test
CREATE VIEW table1 (device STRING TAG, s1 INT32 FIELD, s2 INT32 FIELD, s3 TEXT FIELD) as root.vehicle.**
USE test
select s1 between 1 and 2, time between 0 and 1 from table1 where time between 1 and 3
select s1 between 1 and 2 as r1, time between 0 and 1 as r2 from table1 where time between 1 and 3
select s1 between 1 and 2, time between 0 and 1 from table1 where time between 1 and 3 order by device
